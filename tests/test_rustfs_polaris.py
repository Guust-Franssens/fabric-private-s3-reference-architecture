"""Opt-in local compatibility test: RUN_RUSTFS_PROBE=1 uv run pytest -q tests/test_rustfs_polaris.py.

Requires Linux (or WSL) with local Docker and ports 9000 and 8181 free. No Azure, Fabric or existing bucket is used.
"""

from contextlib import contextmanager
import http.client
import json
import os
from pathlib import Path
import secrets
import ssl
import subprocess
import time
from types import SimpleNamespace
from typing import Iterator

import boto3
from botocore.exceptions import ClientError
import pyarrow as pa
from pyiceberg.catalog import load_catalog
import pytest

from infra import polaris_start as polaris, rustfs_start
from infra.rustfs import lab_admin
from scripts import reset_demo, setup_rustfs
from scripts.build_inventory_raw_dumps import build
from tests.inventory_medallion.support import contract
from tests.support import tls_pair

pytestmark = pytest.mark.skipif(os.getenv("RUN_RUSTFS_PROBE") != "1", reason="requires disposable Docker services")
RUSTFS = rustfs_start.IMAGE
S3_URL = "https://localhost:9000"
POLARIS_URL = "https://localhost:8181/api/catalog"


@contextmanager
def _container(image: str, environment: dict[str, str], *args: str, command: tuple[str, ...] = ()) -> Iterator[str]:
    # Keep generated secrets off the host command line and remove anonymous volumes on exit.
    result = subprocess.run(
        ["docker", "run", "--rm", "-d", "--env-file", "/dev/stdin", *args, image, *command],
        input="".join(f"{key}={value}\n" for key, value in environment.items()),
        text=True,
        stdout=subprocess.PIPE,
        check=True,
    )
    container = result.stdout.strip()
    try:
        yield container
    finally:
        subprocess.run(["docker", "rm", "-fv", container], check=True, stdout=subprocess.DEVNULL)


def _wait(port: int, path: str, ca: Path) -> None:
    context = ssl.create_default_context(cafile=str(ca))
    for _ in range(90):
        connection = http.client.HTTPSConnection("localhost", port, context=context, timeout=2)
        try:
            connection.request("GET", path)
            status = connection.getresponse().status
            if status == 200 or (port == 8181 and status == 401):
                return
        except ssl.SSLCertVerificationError:
            raise
        except OSError:
            pass  # The listener can accept and close a connection during startup.
        finally:
            connection.close()
        time.sleep(1)
    pytest.fail(f"Local service on {port} did not become ready.")


def _provision(container: str, ca: Path, admin: dict, user: dict) -> None:
    seeds = ca.parent.parent.parent / "seeds"
    build(setup_rustfs.ROOT / "data" / "inventory" / "source_snapshot.json", seeds)
    public = setup_rustfs._public_inputs(  # pylint: disable=protected-access
        SimpleNamespace(s3_fqdn="localhost"), ca, seeds
    )
    users = {
        "reader": {"access_key": "inventory-reader", "secret_key": secrets.token_urlsafe(30)},
        "reset": {"access_key": secrets.token_hex(10), "secret_key": secrets.token_urlsafe(30)},
        "polaris": user,
    }
    lab_admin.provision(container, public, admin, users)
    with pytest.raises(ValueError, match="not empty"):
        lab_admin.provision(container, public, admin, users)
    for role in ("reader", "reset"):
        client = boto3.client(
            "s3",
            endpoint_url=S3_URL,
            region_name="us-east-1",
            verify=str(ca),
            aws_access_key_id=users[role]["access_key"],
            aws_secret_access_key=users[role]["secret_key"],
        )
        if role == "reset":
            assert client.get_bucket_versioning(Bucket=polaris.BUCKET).get("Status") is None
            assert not reset_demo.inspect_table_prefix(client, polaris.BUCKET, "iceberg/gold/gd_fct_replenishment/")
        with pytest.raises(ClientError) as denied:
            client.put_object(Bucket=polaris.BUCKET, Key="iceberg/gold/gd_fct_replenishment/denied", Body=b"test")
        assert denied.value.response["Error"]["Code"] == "AccessDenied"


def _exercise_catalog(root_secret: str, ca: Path) -> None:
    # The two containers share a network namespace so the same local S3 URL works for Polaris and PyIceberg.
    config = {"s3_fqdn": "localhost", "polaris_fqdn": "localhost", "host_ip": "127.0.0.1"}
    client = polaris.PolarisClient(config, ca.read_text(encoding="ascii"))
    writer_secret = secrets.token_hex(24)
    values = {"root": {"client_id": "root", "client_secret": root_secret}, "fabric_secret": writer_secret}
    writer = polaris.bootstrap_catalog(client, config, values)
    helpers = contract()
    catalog = load_catalog(
        "probe",
        **{
            "type": "rest",
            "uri": POLARIS_URL,
            "oauth2-server-uri": f"{POLARIS_URL}/v1/oauth/tokens",
            "warehouse": polaris.CATALOG,
            "credential": f"{writer}:{writer_secret}",
            "scope": f"PRINCIPAL_ROLE:{polaris.PRINCIPAL_ROLE}",
            "header.Polaris-Realm": polaris.REALM,
            "header.X-Iceberg-Access-Delegation": "vended-credentials",
            "s3.endpoint": S3_URL,
            "s3.region": "us-east-1",
            "ssl": {"cabundle": str(ca)},
            "py-io-impl": f"{helpers['IO_MODULE']}.TrustedS3FileIO",
            helpers["CA_FILE_PROPERTY"]: str(ca),
        },
    )
    catalog.create_namespace("gold")
    name = "gold.gd_fct_replenishment"
    data = pa.table({"suggested_units": [373]})
    table = catalog.create_table(name, schema=data.schema, location=polaris.BASE_LOCATION + name.replace(".", "/"))
    helpers["require_vended_credentials"](table, tuple(name.split(".")))
    table.append(data)
    first = table.current_snapshot().snapshot_id
    table = catalog.load_table(name)
    table.append(pa.table({"suggested_units": [5]}))
    table = catalog.load_table(name)
    assert table.current_snapshot().snapshot_id != first
    assert sorted(table.scan().to_arrow()["suggested_units"].to_pylist()) == [5, 373]
    assert polaris.bootstrap_catalog(client, config, values, existing_id=writer) == writer
    _check_scope(table.io.properties, name.replace(".", "/"), ca)
    catalog.drop_table(name)
    assert not catalog.table_exists(name)
    # A non-purging cutover must leave the original Iceberg metadata readable for rollback.
    assert table.io.new_input(table.metadata_location).exists()


def _check_scope(props: dict[str, str], path: str, ca: Path) -> None:
    storage = boto3.client(
        "s3",
        endpoint_url=S3_URL,
        region_name="us-east-1",
        verify=str(ca),
        aws_access_key_id=props["s3.access-key-id"],
        aws_secret_access_key=props["s3.secret-access-key"],
        aws_session_token=props["s3.session-token"],
    )
    prefix = f"iceberg/{path}/"
    assert storage.list_objects_v2(Bucket=polaris.BUCKET, Prefix=prefix)["KeyCount"] > 0
    with pytest.raises(ClientError) as denied:
        storage.put_object(Bucket=polaris.BUCKET, Key="iceberg/gold/other/foreign", Body=b"outside")
    assert denied.value.response["Error"]["Code"] == "AccessDenied"


def _runtime_files(runtime: Path, admin: dict[str, str]) -> Path:
    # Both non-root containers need read access inside the private test directory.
    tls = runtime / "tls"
    tls.mkdir(parents=True)
    runtime.chmod(0o755)
    tls.chmod(0o755)
    for filename, pem in zip(("rustfs_cert.pem", "rustfs_key.pem", "ca.pem"), tls_pair("localhost"), strict=True):
        (tls / filename).write_text(pem, encoding="ascii")
        (tls / filename).chmod(0o444)
    for name, value in admin.items():
        (runtime / name).write_text(value, encoding="ascii")
        (runtime / name).chmod(0o444)
    return tls / "ca.pem"


def test_rustfs_polaris(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Use a regular RustFS IAM user for STS and only Polaris-vended credentials for table IO."""
    monkeypatch.setenv("NO_PROXY", "127.0.0.1,localhost")
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    compose = json.loads(Path(polaris.__file__).with_name("polaris-compose.json").read_text(encoding="utf-8"))
    root_secret = secrets.token_hex(24)
    user = {"access_key": secrets.token_hex(10), "secret_key": secrets.token_urlsafe(30)}
    admin = {"access_key": secrets.token_hex(10), "secret_key": secrets.token_urlsafe(30)}
    runtime = tmp_path / "runtime"
    ca = _runtime_files(runtime, admin)
    storage = {
        "RUSTFS_ACCESS_KEY_FILE": "/run/rustfs/access_key",
        "RUSTFS_SECRET_KEY_FILE": "/run/rustfs/secret_key",
        "RUSTFS_CONSOLE_ENABLE": "false",
        "RUSTFS_TLS_PATH": "/run/rustfs/tls",
    }
    server = {
        "POLARIS_BOOTSTRAP_CREDENTIALS": f"{polaris.REALM},root,{root_secret}",
        "polaris.realm-context.realms": polaris.REALM,
        "polaris.storage.aws.access-key": user["access_key"],
        "polaris.storage.aws.secret-key": user["secret_key"],
        "QUARKUS_OTEL_SDK_DISABLED": "true",
        "QUARKUS_HTTP_INSECURE_REQUESTS": "disabled",
        "QUARKUS_HTTP_SSL_PORT": "8181",
        "QUARKUS_HTTP_SSL_CERTIFICATE_FILES": "/tls/rustfs_cert.pem",
        "QUARKUS_HTTP_SSL_CERTIFICATE_KEY_FILES": "/tls/rustfs_key.pem",
        "JAVA_OPTS_APPEND": "-Djavax.net.ssl.trustStore=/tmp/test-ca -Djavax.net.ssl.trustStorePassword=changeit",
    }
    java = (
        "keytool -importcert -noprompt -keystore /tmp/test-ca -storepass changeit -file /tls/ca.pem; "
        "exec /opt/jboss/container/java/run/run-java.sh"
    )
    with _container(
        RUSTFS, storage, "-v", f"{runtime}:/run/rustfs:ro", "-p", "127.0.0.1:9000:9000", "-p", "127.0.0.1:8181:8181"
    ) as container:
        _wait(9000, "/health/ready", ca)
        _provision(container, ca, admin, user)
        with _container(
            compose["services"]["polaris"]["image"],
            server,
            "-v",
            f"{ca.parent}:/tls:ro",
            "--network",
            f"container:{container}",
            "--entrypoint",
            "/bin/sh",
            command=("-ec", java),
        ):
            _wait(8181, "/api/catalog/v1/config", ca)
            _exercise_catalog(root_secret, ca)
