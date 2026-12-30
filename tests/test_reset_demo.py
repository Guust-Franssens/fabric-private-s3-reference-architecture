"""Exercise scoped Polaris reset behavior with in-memory catalog and S3 adapters."""

import json

import pytest

from scripts import polaris_targets, reset_demo

BUCKET = "inventory-test-store"
POLARIS_URI = "https://polaris.example.invalid:8181/api/catalog"
RESET_ARGS = [
    "--bucket",
    BUCKET,
    "--endpoint",
    "https://s3.example.invalid:9000",
    "--polaris-uri",
    POLARIS_URI,
    "--vault-url",
    "https://demo-vault.vault.azure.net",
]
# By default only the Spark tables are registered; the polars tables exist only after a polars run.
TABLE_LOCATIONS = {
    (namespace, table): f"s3://{BUCKET}/iceberg/{namespace}/{table}" for namespace, table in polaris_targets.TABLES
}
POLARS_LOCATIONS = {
    (namespace, table): f"s3://{BUCKET}/iceberg/{namespace}/{table}"
    for namespace, table in polaris_targets.POLARS_TABLES
}


class FakeS3:
    """Implement only the read-only S3 calls used to verify reset scope."""

    def __init__(self, objects: dict[str, int] | None = None, versioning: str | None = None) -> None:
        self.objects = dict(objects or {})
        self.versioning = versioning
        self.listed: list[str] = []

    def get_bucket_versioning(self, *, Bucket: str) -> dict:  # pylint: disable=invalid-name
        """Return the configured bucket versioning state."""
        assert Bucket == BUCKET
        return {"Status": self.versioning} if self.versioning else {}

    def list_objects_v2(self, *, Bucket: str, Prefix: str, MaxKeys: int) -> dict:  # pylint: disable=invalid-name
        """Return a complete listing of precisely the requested table path."""
        assert Bucket == BUCKET and MaxKeys == reset_demo.MAX_KEYS
        self.listed.append(Prefix)
        rows = [{"Key": key, "Size": size} for key, size in self.objects.items() if key.startswith(Prefix)]
        return {"Name": Bucket, "Prefix": Prefix, "Contents": rows, "KeyCount": len(rows), "IsTruncated": False}


class FakeCatalog:
    """Track only catalog table lookups and their explicitly requested purge operations."""

    def __init__(
        self,
        client: FakeS3,
        locations: dict[tuple[str, str], str] | None = None,
        managed_objects: set[str] | None = None,
    ) -> None:
        self.client = client
        self.locations = dict(locations or TABLE_LOCATIONS)
        self.managed_objects = set(client.objects if managed_objects is None else managed_objects)
        self.looked_up: list[tuple[str, str]] = []
        self.dropped: list[tuple[str, str]] = []

    def table_location(self, namespace: str, table: str) -> str | None:
        """Return the configured table location."""
        self.looked_up.append((namespace, table))
        return self.locations.get((namespace, table))

    def drop_table(self, namespace: str, table: str) -> None:
        """Simulate Polaris deleting the registered table and its Iceberg objects."""
        self.dropped.append((namespace, table))
        self.locations.pop((namespace, table), None)
        prefix = reset_demo._table_prefix(namespace, table)  # pylint: disable=protected-access
        for key in list(self.client.objects):
            if key in self.managed_objects and key.startswith(prefix):
                del self.client.objects[key]


def _client(objects: dict[str, int] | None = None, versioning: str | None = None) -> tuple[FakeS3, FakeCatalog]:
    s3 = FakeS3(objects, versioning)
    return s3, FakeCatalog(s3)


def test_plan_never_contacts_polaris_key_vault_or_s3(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The default plan validates target syntax locally without authenticating or listing."""
    monkeypatch.setattr(reset_demo.boto3, "client", lambda *_args, **_kwargs: pytest.fail("unexpected S3 access"))
    monkeypatch.setattr(reset_demo, "_managed_identity_token", lambda: pytest.fail("unexpected Key Vault access"))
    assert reset_demo.main(RESET_ARGS) == 0
    output = capsys.readouterr().out
    assert "PLAN ONLY" in output and "No Polaris, Key Vault or S3 calls" in output
    assert "bronze.br_inventory_stock" in output and "gold.gd_fct_replenishment" in output
    assert "bronze.br_inventory_stock_polars" in output and "gold.gd_fct_replenishment_polars" in output
    assert "namespaces are never dropped" in output


@pytest.mark.parametrize("flag", ["--con", "--confir"])
def test_reset_rejects_abbreviated_confirmation(flag: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """A partial confirmation must stop before authentication."""
    monkeypatch.setattr(reset_demo, "_managed_identity_token", lambda: pytest.fail("unexpected Key Vault access"))
    with pytest.raises(SystemExit) as error:
        reset_demo.main([*RESET_ARGS, flag])
    assert error.value.code == 2


def test_reset_purges_only_fixed_tables_and_preserves_v1_and_unknown_paths() -> None:
    """Catalog purge is scoped to the ten v2 tables; no bucket-root or legacy path is listed."""
    objects = {
        "iceberg/bronze/br_inventory_stock/metadata/v1.metadata.json": 120,
        "iceberg/silver/sl_inventory/data/part.parquet": 240,
        "iceberg/gold/gd_agg_inventory_site/data/part.parquet": 360,
        "bronze/br_inventory_stock/_delta_log/00000000000000000000.json": 40,
        "staging/input.csv": 20,
        "iceberg/gold/unlisted_table/data/unknown.parquet": 30,
        "iceberg/misc/keep.txt": 10,
    }
    client, catalog = _client(objects)
    counts = reset_demo.reset(client, BUCKET, catalog)
    assert counts == {
        "bronze.br_inventory_stock": 1,
        "silver.audit_inventory_rejected": 0,
        "silver.sl_inventory": 1,
        "gold.gd_agg_inventory_site": 1,
        "gold.gd_fct_replenishment": 0,
        **{f"{namespace}.{table}": 0 for namespace, table in polaris_targets.POLARS_TABLES},
    }
    assert catalog.dropped == list(polaris_targets.TABLES)
    assert client.objects == {
        "bronze/br_inventory_stock/_delta_log/00000000000000000000.json": 40,
        "staging/input.csv": 20,
        "iceberg/gold/unlisted_table/data/unknown.parquet": 30,
        "iceberg/misc/keep.txt": 10,
    }
    prefixes = {reset_demo._table_prefix(*table) for table in reset_demo.RESET_TABLES}  # pylint: disable=protected-access
    assert set(client.listed) == prefixes
    assert len(client.listed) == 2 * len(reset_demo.RESET_TABLES) == 20


def test_missing_catalog_table_with_objects_is_treated_as_orphan() -> None:
    """Unregistered files in a fixed table path are preserved and block all catalog deletion."""
    client, catalog = _client({"iceberg/bronze/br_inventory_stock/data/orphan.parquet": 1})
    catalog.locations.pop(("bronze", "br_inventory_stock"))
    with pytest.raises(ValueError, match="Orphan objects"):
        reset_demo.reset(client, BUCKET, catalog)
    assert client.objects == {"iceberg/bronze/br_inventory_stock/data/orphan.parquet": 1}
    assert not catalog.dropped


def test_catalog_location_mismatch_blocks_every_drop() -> None:
    """A table whose registered location escaped its fixed namespace path is never purged."""
    client, catalog = _client({"iceberg/bronze/br_inventory_stock/data/part.parquet": 1})
    catalog.locations[("bronze", "br_inventory_stock")] = f"s3://{BUCKET}/iceberg/other/table"
    with pytest.raises(ValueError, match="outside its fixed v2 table path"):
        reset_demo.reset(client, BUCKET, catalog)
    assert not catalog.dropped and client.objects


def test_reset_blocks_replay_when_catalog_entry_remains(monkeypatch: pytest.MonkeyPatch) -> None:
    """Empty S3 paths alone do not establish that the catalog is ready for replay."""
    client, catalog = _client()
    monkeypatch.setattr(catalog, "drop_table", lambda *_args: None)
    monkeypatch.setattr(reset_demo, "PURGE_TIMEOUT_SECONDS", 0)
    with pytest.raises(RuntimeError, match=r"bronze\.br_inventory_stock:catalog"):
        reset_demo.reset(client, BUCKET, catalog)


def test_unmanaged_object_under_table_path_is_not_deleted(monkeypatch: pytest.MonkeyPatch) -> None:
    """Polaris purge leaves unreferenced objects alone, and reset reports the incomplete cleanup."""
    unknown = "iceberg/bronze/br_inventory_stock/notes/unmanaged.txt"
    client = FakeS3({unknown: 1})
    catalog = FakeCatalog(client, managed_objects=set())
    monkeypatch.setattr(reset_demo, "PURGE_TIMEOUT_SECONDS", 0)
    with pytest.raises(RuntimeError, match="did not clear"):
        reset_demo.reset(client, BUCKET, catalog)
    assert unknown in client.objects


@pytest.mark.parametrize("status", ["Enabled", "Suspended"])
def test_versioned_bucket_is_never_reset(status: str) -> None:
    """A versioned bucket fails before any Polaris or object-listing calls."""
    client, catalog = _client(versioning=status)
    with pytest.raises(ValueError, match="versioning"):
        reset_demo.reset(client, BUCKET, catalog)
    assert not client.listed and not catalog.looked_up and not catalog.dropped


def test_incomplete_listing_blocks_all_catalog_deletes(monkeypatch: pytest.MonkeyPatch) -> None:
    """A truncated or malformed object listing cannot be treated as an empty table path."""
    client, catalog = _client({"iceberg/bronze/br_inventory_stock/data/part.parquet": 1})
    original = client.list_objects_v2

    def incomplete(**kwargs: object) -> dict:
        result = original(**kwargs)
        if kwargs["Prefix"] == "iceberg/gold/gd_fct_replenishment/":
            result["IsTruncated"] = True
        return result

    monkeypatch.setattr(client, "list_objects_v2", incomplete)
    with pytest.raises(ValueError, match="continuation"):
        reset_demo.reset(client, BUCKET, catalog)
    assert not catalog.dropped


def test_polaris_drop_requests_purge_true(monkeypatch: pytest.MonkeyPatch) -> None:
    """The reset sends the explicit REST purge flag and required realm header."""
    requests: list[tuple[str, str, dict[str, str], bytes | None]] = []

    def fake_request(
        url: str,
        method: str,
        headers: dict[str, str],
        body: bytes | None = None,
        **_kwargs: object,
    ) -> tuple[int, bytes]:
        requests.append((url, method, headers, body))
        if method == "POST":
            return 200, b'{"access_token":"opaque-token"}'
        return 204, b""

    monkeypatch.setattr(reset_demo, "_json_request", fake_request)
    client = reset_demo.PolarisResetClient(
        POLARIS_URI,
        {"realm": "INVENTORY", "client_id": "root-client", "client_secret": "secret"},
        None,
    )
    client.drop_table("bronze", "br_inventory_stock")
    oauth_url, oauth_method, oauth_headers, oauth_body = requests[0]
    drop_url, drop_method, drop_headers, _ = requests[1]
    assert oauth_url.endswith("/v1/oauth/tokens") and oauth_method == "POST"
    assert oauth_headers["Polaris-Realm"] == "INVENTORY"
    assert oauth_headers["Authorization"].startswith("Basic ")
    assert b"PRINCIPAL_ROLE%3AALL" in (oauth_body or b"")
    assert drop_url.endswith("/v1/inventory_v2/namespaces/bronze/tables/br_inventory_stock?purgeRequested=true")
    assert drop_method == "DELETE"
    assert drop_headers["Polaris-Realm"] == "INVENTORY"
    assert drop_headers["Authorization"] == "Bearer opaque-token"


@pytest.mark.parametrize(
    "uri",
    [
        "http://polaris.example.invalid:8181/api/catalog",
        "https://Polaris.example.invalid:8181/api/catalog",
        "https://user:pass@polaris.example.invalid:8181/api/catalog",
        "https://polaris.example.invalid:8181/api/catalog/",
        "https://polaris.example.invalid:8181/api/catalog?token=x",
        "https://polaris.example.invalid:9999/api/catalog",
    ],
)
def test_rejects_unsafe_polaris_uri(uri: str) -> None:
    """Only the fixed private HTTPS catalog endpoint is accepted."""
    with pytest.raises(ValueError):
        reset_demo.validate_polaris_uri(uri)


@pytest.mark.parametrize(
    "endpoint",
    [
        "http://s3.example.invalid",
        "https://user:pass@s3.example.invalid",
        "https://s3.example.invalid/path",
        "https://s3.example.invalid?token=x",
        "https://s3.example.invalid:99999",
    ],
)
def test_rejects_unsafe_s3_endpoint_without_access(endpoint: str) -> None:
    """Only unambiguous HTTPS hostnames with no URL credentials or paths are accepted."""
    with pytest.raises(ValueError):
        reset_demo.validate_target(BUCKET, endpoint, "us-east-1")


def test_root_secret_shape_rejects_extra_or_missing_fields(monkeypatch: pytest.MonkeyPatch) -> None:
    """The root identity is accepted only in the documented, exact JSON shape."""
    monkeypatch.setattr(
        reset_demo,
        "_vault_secret",
        lambda *_args: json.dumps({"realm": "INVENTORY", "client_id": "id", "client_secret": "secret", "extra": "x"}),
    )
    monkeypatch.setattr(reset_demo, "_managed_identity_token", lambda: "token")
    with pytest.raises(ValueError, match="unexpected shape"):
        reset_demo._root_credentials("https://demo-vault.vault.azure.net")  # pylint: disable=protected-access


def test_reset_credentials_shape_rejects_extra_or_missing_fields(monkeypatch: pytest.MonkeyPatch) -> None:
    """The S3 reset identity is accepted only in the documented, exact JSON shape."""
    monkeypatch.setattr(
        reset_demo,
        "_vault_secret",
        lambda *_args: json.dumps({"access_key": "id", "secret_key": "secret", "extra": "x"}),
    )
    monkeypatch.setattr(reset_demo, "_managed_identity_token", lambda: "token")
    with pytest.raises(ValueError, match="unexpected shape"):
        reset_demo._reset_credentials("https://demo-vault.vault.azure.net")  # pylint: disable=protected-access


def test_confirmed_reset_uses_vault_reset_identity(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A confirmed reset passes the provisioned S3 identity to Boto3 without printing it."""
    root_secret = json.dumps({"realm": "INVENTORY", "client_id": "root-id", "client_secret": "root-secret"})
    reset_secret = json.dumps({"access_key": "reset-id", "secret_key": "reset-secret"})
    secrets = {
        reset_demo.POLARIS_ROOT_SECRET: root_secret,
        reset_demo.S3_RESET_SECRET: reset_secret,
    }
    calls: list[tuple[str, dict[str, object]]] = []

    monkeypatch.setattr(reset_demo, "_managed_identity_token", lambda: "vault-token")
    monkeypatch.setattr(reset_demo, "_vault_secret", lambda _url, name, _token: secrets[name])
    monkeypatch.setattr(reset_demo, "PolarisResetClient", lambda *_args: object())

    def fake_s3_client(service_name: str, **kwargs: object) -> object:
        calls.append((service_name, kwargs))
        return object()

    monkeypatch.setattr(reset_demo.boto3, "client", fake_s3_client)
    monkeypatch.setattr(reset_demo, "reset", lambda *_args: {"bronze.br_inventory_stock": 0})

    assert reset_demo.main([*RESET_ARGS, "--confirm"]) == 0

    assert len(calls) == 1
    service_name, kwargs = calls[0]
    assert service_name == "s3"
    assert kwargs["aws_access_key_id"] == "reset-id"
    assert kwargs["aws_secret_access_key"] == "reset-secret"
    output = capsys.readouterr().out
    assert "reset-id" not in output and "reset-secret" not in output


def test_reset_table_lists_keep_the_five_cutover_tables_first() -> None:
    """The cutover keeps its five tables; reset adds exactly their polars twins in the same schemas."""
    assert len(polaris_targets.TABLES) == 5
    assert polaris_targets.RESET_TABLES == polaris_targets.TABLES + polaris_targets.POLARS_TABLES
    assert [(namespace, f"{table}_polars") for namespace, table in polaris_targets.TABLES] == list(
        polaris_targets.POLARS_TABLES
    )


def test_table_prefixes_end_with_a_slash_and_never_nest() -> None:
    """br_inventory_stock/ can never select br_inventory_stock_polars/ objects, or the reverse."""
    prefixes = [reset_demo._table_prefix(*table) for table in reset_demo.RESET_TABLES]  # pylint: disable=protected-access
    assert all(prefix.endswith("/") for prefix in prefixes)
    assert not [(a, b) for a in prefixes for b in prefixes if a != b and b.startswith(a)]


def test_spark_and_polars_twins_are_reset_independently() -> None:
    """Objects of one twin are neither counted nor purged as the other twin's objects."""
    spark = "iceberg/bronze/br_inventory_stock/data/spark.parquet"
    polars = "iceberg/bronze/br_inventory_stock_polars/data/polars.parquet"
    client = FakeS3({spark: 1, polars: 2})
    catalog = FakeCatalog(
        client, {("bronze", "br_inventory_stock_polars"): POLARS_LOCATIONS[("bronze", "br_inventory_stock_polars")]}
    )
    catalog.managed_objects = {polars}
    with pytest.raises(ValueError, match=r"Orphan objects exist under iceberg/bronze/br_inventory_stock/;"):
        reset_demo.reset(client, BUCKET, catalog)
    assert not catalog.dropped and client.objects == {spark: 1, polars: 2}
    del client.objects[spark]
    counts = reset_demo.reset(client, BUCKET, catalog)
    assert counts["bronze.br_inventory_stock"] == 0 and counts["bronze.br_inventory_stock_polars"] == 1
    assert catalog.dropped == [("bronze", "br_inventory_stock_polars")]
    assert not client.objects


def test_listing_that_ignores_the_trailing_slash_is_rejected() -> None:
    """An S3 listing that returns a sibling twin's keys is refused before any purge."""
    client, catalog = _client({"iceberg/bronze/br_inventory_stock_polars/data/polars.parquet": 1})
    original = client.list_objects_v2

    def loose(*, Bucket: str, Prefix: str, MaxKeys: int) -> dict:  # pylint: disable=invalid-name
        page = original(Bucket=Bucket, Prefix=Prefix.rstrip("/"), MaxKeys=MaxKeys)
        return {**page, "Prefix": Prefix}

    client.list_objects_v2 = loose  # type: ignore[method-assign]
    with pytest.raises(ValueError, match="invalid Iceberg table listing"):
        reset_demo.reset(client, BUCKET, catalog)
    assert not catalog.dropped


def test_orphan_under_absent_polars_registration_blocks_every_drop() -> None:
    """Skipping an absent polars table never skips the orphan check for its path."""
    orphan = "iceberg/gold/gd_fct_replenishment_polars/data/orphan.parquet"
    client, catalog = _client({orphan: 1, "iceberg/bronze/br_inventory_stock/data/part.parquet": 1})
    with pytest.raises(ValueError, match="Orphan objects exist under iceberg/gold/gd_fct_replenishment_polars/"):
        reset_demo.reset(client, BUCKET, catalog)
    assert not catalog.dropped
    assert orphan in client.objects


def test_reset_purges_registered_polars_tables(monkeypatch: pytest.MonkeyPatch) -> None:
    """Registered polars tables are dropped with purge; tables are the only Polaris targets."""
    objects = {f"iceberg/{namespace}/{table}/data/part.parquet": 1 for namespace, table in reset_demo.RESET_TABLES}
    client = FakeS3(objects)
    catalog = FakeCatalog(client, TABLE_LOCATIONS | POLARS_LOCATIONS)
    monkeypatch.setattr(catalog, "drop_namespace", lambda *_args: pytest.fail("namespace dropped"), raising=False)
    counts = reset_demo.reset(client, BUCKET, catalog)
    assert set(counts) == {f"{namespace}.{table}" for namespace, table in reset_demo.RESET_TABLES}
    assert catalog.dropped == list(reset_demo.RESET_TABLES)
    assert not client.objects
