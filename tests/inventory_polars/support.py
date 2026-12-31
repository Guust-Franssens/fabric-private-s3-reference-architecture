"""Execute the polars notebook's Python cells against in-memory stand-ins for Fabric, Polaris and dbt."""

# Stand-ins: notebookutils (fs, credentials, runtime, conf, notebook), PyIceberg load_catalog, dbt.cli.main.dbtRunner
# and deltalake. They record what the notebook asks for; they prove nothing about the real services.
# pylint: disable=too-few-public-methods

import ast
import base64
from datetime import datetime, timedelta, timezone
import hashlib
import io
import json
import os
from pathlib import Path
import re
import shutil
import time
from types import ModuleType, SimpleNamespace
from uuid import uuid4
import zipfile

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID
import pyarrow as pa

from scripts.build_inventory_raw_dumps import build
from tests.evidence_support import WRITER, EvidenceServer

ROOT = Path(__file__).resolve().parents[2]
NOTEBOOK = ROOT / "fabric" / "notebooks" / "inventory_nb_000_medallion_polars.ipynb"
MUTATION_ENV = "INVENTORY_POLARS_MUTATION"
DEFINITIONS = (
    "session",
    "imports",
    "contracts",
    "tls-credentials",
    "secret-tools",
    "payload-tools",
    "dbt-tools",
    "output-tools",
    "verify-tools",
    "onelake-tools",
)
RUN_CELLS = ("setup", "build", "verify", "publish", "onelake", "finish")
CLIENT_ID = "fabric-client-7Kq2"
CLIENT_SECRET = "s3cr3t-Polaris-Value-9xZ"
BEARER_TOKEN = "polaris-oauth-access-4f9c1e"
STORAGE_TOKEN = "eyJhbGciOiJub25lIn0.eyJzdG9yYWdlIjoidGVzdCJ9.c2lnbmF0dXJl"
ONELAKE_HOST = "onelake.dfs.fabric.microsoft.com"
VENDED = {
    "s3.access-key-id": "vended-access-key-1",
    "s3.secret-access-key": "vended-secret-key-1",
    "s3.session-token": "vended-session-token-1",
}
PARAMETERS = {
    "KEY_VAULT_URL": "https://local-test.vault.azure.net",
    "S3_ENDPOINT": "https://private.example.test:9000",
    "POLARIS_URI": "https://polaris.local.test:8181/api/catalog",
}
# name -> (cell, exact source, replacement); each must match exactly once.
MUTATIONS = {
    "fixture-sha": ("dbt-tools", "if expected is not None and digest != expected:", "if False:"),
    "placeholder": ("payload-tools", "if not encoded or not digest:", "if False:"),
    "payload-sha": ("payload-tools", "if hashlib.sha256(data).hexdigest() != digest:", "if False:"),
    "allowlist": ("payload-tools", "if not PAYLOAD_FILE.fullmatch(name) or name in names:", "if name in names:"),
    "raw-header": ("dbt-tools", "if next(reader, None) != list(RAW_FIELDS):", "if next(reader, None) is None:"),
    "env-clear": ("dbt-tools", "os.environ.pop(name, None)", "pass"),
    "secret-scan": (
        "secret-tools",
        "if any(secret in text for secret in secret_forms()) or any(shape.search(text) for shape in shapes):",
        "if False:",
    ),
    "secret-signed-query": ("secret-tools", "shapes = (JWT, BEARER, SIGNED_QUERY)", "shapes = (JWT, BEARER)"),
    "signed-query-mask": ("secret-tools", r"""(?!\*\*\*(?:$|[&\s\"']|\\(?:[\"\\/bfnrt]|u[0-9A-Fa-f]{{4}})))""", ""),
    "signed-query-json-escape": ("secret-tools", r"""|\\(?:[\"\\/bfnrt]|u[0-9A-Fa-f]{{4}})))""", "))"),
    "signed-query-separator": ("secret-tools", 'rf"(?i)[?&](?:{SIGNED_NAMES})', 'rf"(?i)(?:{SIGNED_NAMES})'),
    "secret-escaped": ("secret-tools", "(secret, json.dumps(secret)[1:-1])", "(secret,)"),
    "planner": ("dbt-tools", '"POLARS_ICEBERG_PLANNER",', '"POLARS_ICEBERG_PLANNER_UNUSED",'),
    "sanitize": ("secret-tools", 'text = text.replace(secret, "***")', "text = text"),
    "profile-secret": (
        "dbt-tools",
        '"credential": "{{ env_var(\'DBT_ENV_SECRET_POLARIS_CREDENTIAL\') }}",',
        "\"credential\": f\"{principal['client_id']}:{principal['client_secret']}\",",
    ),
    "unparseable-artifact": ("dbt-tools", "(frozen / name).unlink()\n            continue", "pass"),
    "lineage-skip": ("build", "if LINEAGE_INPUTS <= set(artifact_texts):", "if True:"),
    "retry-note": ("output-tools", "to {outputs['artifacts']}; {RETRY_NOTE}.\"", "to {outputs['artifacts']}.\""),
    "docs-target": (
        "dbt-tools",
        'dbt_args("docs generate", project_dir, profiles_dir, docs_target)',
        'dbt_args("docs generate", project_dir, profiles_dir)',
    ),
    "vars-execution-id": ("dbt-tools", '"execution_id": execution_id,', '"execution_id": EXECUTION_ID,'),
    "vars-guard": ("dbt-tools", '"guard": False,', '"guard": True,'),
    "location-check": ("verify-tools", "if table.location() != table_location(S3_BUCKET, table_name):", "if False:"),
    "execution-id-check": ("verify-tools", "if column is not None and data.num_rows and", "if False and"),
    "fixture-counts": ("verify-tools", "if SNAPSHOT_DATE == FIXTURE_DATE and any(", "if False and any("),
    "onelake-limit": (
        "onelake-tools",
        'f"SELECT COUNT(*) AS n FROM (SELECT 1 FROM t LIMIT {int(limit)}) AS bounded"',
        '"SELECT COUNT(*) AS n FROM t"',
    ),
    "refuse-existing": ("output-tools", "if notebookutils.fs.exists(path):", "if False:"),
    "no-overwrite": (
        "output-tools",
        "notebookutils.fs.put(path, text, False)",
        "notebookutils.fs.put(path, text, True)",
    ),
    "mount-listing": (
        "dbt-tools",
        "found = sorted(os.listdir(LAKEHOUSE_MOUNT / RAW_SHORTCUT_PATH))",
        "found = sorted(entry.name for entry in notebookutils.fs.ls(source_uri))",
    ),
    "bearer-setup": ("setup", "remember_token(open_catalog())", "open_catalog()"),
    "bearer-verify": ("verify", "remember_token(verification_catalog)", "None"),
    "other-date-tests": ("dbt-tools", 'expected[("test", "pass")] -= 1', "pass"),
    "ls-one-entry": ("dbt-tools", "entries[0] if len(entries) == 1 else None", "entries[0] if entries else None"),
    "ls-name": ("dbt-tools", "entry is None or entry.name != name or", "entry is None or"),
    "ls-is-dir": ("dbt-tools", "entry.isDir or not entry.isFile:", "not entry.isFile:"),
    "ls-is-file": ("dbt-tools", "entry.isDir or not entry.isFile:", "entry.isDir:"),
    "ls-size-min": (
        "dbt-tools",
        "if not 0 < entry.size <= MAX_FILE_BYTES:",
        "if not 0 <= entry.size <= MAX_FILE_BYTES:",
    ),
    "ls-size-max": ("dbt-tools", "if not 0 < entry.size <= MAX_FILE_BYTES:", "if not 0 < entry.size:"),
    "copy-size": ("dbt-tools", "if len(data) != entry.size:", "if False:"),
    "credential-length": ("tls-credentials", r"[\x21-\x39\x3b-\x7e]{8,256}", r"[\x21-\x39\x3b-\x7e]{1,256}"),
    "remember-length": ("secret-tools", "len(value) >= MIN_SECRET_LENGTH", "len(value) >= 6"),
    "payload-directory": (
        "payload-tools",
        "            name = info.filename\n",
        '            name = info.filename\n            if name.endswith("/"):\n                continue\n',
    ),
    "raw-namespace": (
        "dbt-tools",
        "raw_namespace=onelake_namespace(WORKSPACE_ID),",
        'raw_namespace=f"abfss://{WORKSPACE_ID}@onelake.dfs.fabric.microsoft.com",',
    ),
    "evidence-record": ("output-tools", "published_texts[path] = text", "pass"),
    "evidence-failed-mirror": ("output-tools", "    if not published_texts:\n        return failure\n", ""),
    "evidence-failed-skip": ("output-tools", "    if not published_texts:\n", "    if True:\n"),
    "evidence-mirror-error": (
        "output-tools",
        'return RuntimeError(safe_text(f"{failure_text(failure)} {s3_failure_note(error)}"))',
        "return failure",
    ),
    "evidence-status": ("finish", '"succeeded" if lineage_error is None else "failed"', '"succeeded"'),
    "evidence-raise": ("finish", 'raise RuntimeError(safe_text(f"{lineage_note}{s3_error}"))', "pass"),
    "evidence-receipt": ("finish", 'receipt["s3_evidence"] = publish_s3_evidence(', "publish_s3_evidence("),
    "writer-remember": ("build", 'remember(run_evidence_writer["client_secret"])', "pass"),
}
FAKE_LINEAGE = """
import json
import os
from pathlib import Path

CALLS = []


def openlineage_events(project_dir, target_dir, **kwargs):
    target = Path(target_dir)
    CALLS.append(
        {
            "project_dir": project_dir,
            "target_dir": target_dir,
            "files": sorted(path.name for path in target.iterdir()),
            "manifest": json.loads((target / "manifest.json").read_text(encoding="utf-8")),
            "secret_env": "DBT_ENV_SECRET_POLARIS_CREDENTIAL" in os.environ,
            "kwargs": kwargs,
        }
    )
    mode = os.environ.get("FAKE_LINEAGE_MODE", "ok")
    if mode == "raise":
        raise RuntimeError("lineage broke near " + os.environ["DBT_ENV_SECRET_POLARIS_CREDENTIAL"])
    if mode == "leak":
        return [{"eventType": "COMPLETE", "facet": os.environ["DBT_ENV_SECRET_POLARIS_CREDENTIAL"]}]
    return [{"eventType": "START"}, {"eventType": "COMPLETE"}]
"""
# The real publisher travels in the payload, so the notebook's S3 copy runs its actual code against EvidenceServer.
RUN_EVIDENCE = (ROOT / "lineage" / "run_evidence.py").read_text(encoding="utf-8")


def cells() -> dict[str, str]:
    """Read the committed notebook's code cells; an explicit test-only mutation can alter one in memory."""
    notebook = json.loads(NOTEBOOK.read_text(encoding="utf-8"))
    source = {cell["id"]: "".join(cell["source"]) for cell in notebook["cells"] if cell["cell_type"] == "code"}
    mutation = os.environ.get(MUTATION_ENV, "")
    if mutation:
        cell_id, before, after = MUTATIONS[mutation]
        assert source[cell_id].count(before) == 1, f"Mutation {mutation} target drifted; not a killed mutation."
        source[cell_id] = source[cell_id].replace(before, after)
    return source


def execute(namespace: dict, *cell_ids: str) -> None:
    """Execute notebook cells as written; there is no duplicated implementation."""
    source = cells()
    for cell_id in cell_ids:
        exec(compile(ast.parse(source[cell_id], filename=cell_id), cell_id, "exec"), namespace)  # pylint: disable=exec-used


def public_ca() -> str:
    """A disposable self-signed CA certificate (CA:true), public part only."""
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "Disposable polars test CA")])
    now = datetime.now(timezone.utc)
    builder = x509.CertificateBuilder().serial_number(x509.random_serial_number())
    builder = builder.subject_name(name).issuer_name(name).public_key(key.public_key())
    builder = builder.not_valid_before(now - timedelta(days=1)).not_valid_after(now + timedelta(days=30))
    certificate = builder.add_extension(x509.BasicConstraints(ca=True, path_length=None), True).sign(
        key, hashes.SHA256()
    )
    return certificate.public_bytes(serialization.Encoding.PEM).decode("ascii")


def make_payload(entries: dict[str, str] | None = None) -> tuple[str, str]:
    """A synthetic dbt-project zip (base64, sha256) shaped like the sync script's output."""
    entries = (
        entries
        if entries is not None
        else {
            "dbt/dbt_project.yml": "name: inventory\nprofile: inventory\n",
            "dbt/models/bronze/br_inventory_stock.sql": "select 1\n",
            "lineage/inventory_lineage.py": FAKE_LINEAGE,
            "lineage/run_evidence.py": RUN_EVIDENCE,
        }
    )
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        for name, text in entries.items():
            archive.writestr(name, text)
    data = buffer.getvalue()
    return base64.b64encode(data).decode("ascii"), hashlib.sha256(data).hexdigest()


def raw_exports(folder: Path) -> dict[str, bytes]:
    """The two published fixture CSVs, regenerated from data/inventory/source_snapshot.json."""
    build(ROOT / "data" / "inventory" / "source_snapshot.json", folder)
    (folder / "manifest.json").unlink()
    return {path.name: path.read_bytes() for path in sorted(folder.iterdir())}


def synthetic_tables(execution_id: str) -> dict[tuple[str, str], pa.Table]:
    """Consistent Bronze/Silver/Gold rows with the fixture counts (146/1/144/6/7, 373 units)."""
    risky = {(site, 1): 53 for site in range(1, 7)} | {(1, 2): 55}
    silver, proposals = [], []
    for site in range(1, 7):
        for product in range(1, 25):
            target = risky.get((site, product), 100)
            on_hand = 0 if (site, product) in risky else 100
            silver.append(
                {
                    "site_id": site,
                    "product_id": product,
                    "on_hand_units": on_hand,
                    "daily_demand_units": 1,
                    "lead_time_days": 1,
                    "safety_stock_units": 0,
                    "target_stock_units": target,
                }
            )
            if (site, product) in risky:
                proposals.append(
                    {
                        "site_id": site,
                        "product_id": product,
                        "on_hand_units": 0,
                        "reorder_point_units": 1,
                        "suggested_units": target,
                        "execution_id": execution_id,
                    }
                )
    sites = [
        {
            "site_id": site,
            "inventory_pairs": 24,
            "on_hand_units": sum(row["on_hand_units"] for row in silver if row["site_id"] == site),
            "at_risk_pairs": sum(1 for row in proposals if row["site_id"] == site),
            "proposed_units": sum(row["suggested_units"] for row in proposals if row["site_id"] == site),
            "execution_id": execution_id,
        }
        for site in range(1, 7)
    ]
    return {
        ("bronze", "br_inventory_stock_polars"): pa.Table.from_pylist(
            [{"row_number": index, "_execution_id": execution_id} for index in range(146)]
        ),
        ("silver", "audit_inventory_rejected_polars"): pa.Table.from_pylist(
            [{"row_number": 7, "_execution_id": execution_id}]
        ),
        ("silver", "sl_inventory_polars"): pa.Table.from_pylist(silver),
        ("gold", "gd_agg_inventory_site_polars"): pa.Table.from_pylist(sites),
        ("gold", "gd_fct_replenishment_polars"): pa.Table.from_pylist(proposals),
    }


class FakeFs:
    """In-memory OneLake paths for notebookutils.fs."""

    def __init__(self) -> None:
        self.files: dict[str, bytes] = {}
        self.dirs: set[str] = set()
        self.puts: list[tuple[str, bool]] = []
        # path -> the entries ls returns instead of the real ones, to inject a malformed listing.
        self.listings: dict[str, list] = {}

    def ls(self, path: str) -> list:
        """Like a Python notebook: a file lists itself, but the S3 shortcut folder lists only itself, as a file."""
        if path in self.listings:
            return self.listings[path]
        if path in self.files:
            return [self._info(path)]
        folder = path.rstrip("/")
        if folder.endswith("/Files/staging"):
            return [SimpleNamespace(name="staging", path=folder, size=0, isDir=False, isFile=True)]
        prefix = folder + "/"
        return [self._info(key) for key in self.files if key.startswith(prefix) and "/" not in key[len(prefix) :]]

    def _info(self, key: str) -> SimpleNamespace:
        """The FileInfo fields the notebook reads."""
        return SimpleNamespace(
            name=key.rsplit("/", 1)[-1], path=key, size=len(self.files[key]), isDir=False, isFile=True
        )

    def cp(self, source: str, target: str) -> None:
        """Copy one OneLake file to the local disk."""
        assert target.startswith("file:")
        Path(target.removeprefix("file:")).write_bytes(self.files[source])

    def put(self, path: str, text: str, overwrite: bool = False) -> None:
        """Write text; refuse an existing file unless overwriting."""
        if path in self.files and not overwrite:
            raise FileExistsError(path)
        self.files[path] = text.encode("utf-8")
        self.puts.append((path, overwrite))

    def exists(self, path: str) -> bool:
        """A file, a created directory or a prefix of a file."""
        return path in self.files or path in self.dirs or any(key.startswith(path + "/") for key in self.files)

    def mkdirs(self, path: str) -> None:
        """Record a created directory."""
        self.dirs.add(path)

    def head(self, path: str, max_bytes: int) -> str:
        """First bytes of a file as text."""
        return self.files[path][:max_bytes].decode("utf-8")


class FakeDbt:
    """dbt.cli.main.dbtRunner stand-in: records each call and writes artifacts and tables like a build would."""

    def __init__(self, harness: "Harness") -> None:
        self.harness = harness
        self.mode = "ok"
        self.calls: list[dict] = []

    def module(self) -> ModuleType:
        """The dbt.cli.main module exposing dbtRunner."""
        fake = self

        class DbtRunner:
            """Minimal programmatic dbt invocation."""

            def invoke(self, args: list[str]):
                """Run one recorded dbt command."""
                return fake.invoke(args)

        module = ModuleType("dbt.cli.main")
        module.dbtRunner = DbtRunner
        return module

    def invoke(self, args: list[str]):
        """Record, then act like dbt build or dbt docs generate."""
        options = dict(zip(args, args[1:]))
        options = {key: value for key, value in options.items() if key.startswith("--")}
        command = " ".join(arg for arg in args[: args.index("--project-dir")])
        project_dir, profiles_dir = Path(options["--project-dir"]), Path(options["--profiles-dir"])
        profile = (profiles_dir / "profiles.yml").read_text(encoding="utf-8")
        exports_root = json.loads(profile)["inventory"]["outputs"]["fabric"]["catalogs"][1]["root"]
        self.calls.append(
            {
                "args": list(args),
                "command": command,
                "options": options,
                "vars": json.loads(options["--vars"]),
                "profile": profile,
                "exports": sorted(path.name for path in Path(exports_root).iterdir()),
                "env": {
                    key: os.environ.get(key)
                    for key in ("DBT_ENV_SECRET_POLARIS_CREDENTIAL", "DBT_POLARIS_SCOPE", "POLARS_ICEBERG_PLANNER")
                },
            }
        )
        if self.mode == "raise":
            raise RuntimeError(f"adapter crashed with {os.environ['DBT_ENV_SECRET_POLARIS_CREDENTIAL']}")
        if command == "docs generate":
            return self.docs(project_dir, options.get("--target-path"))
        return self.build(project_dir, json.loads(options["--vars"]))

    def build(self, project_dir: Path, variables: dict):
        """Artifacts in project/target, tables in the harness store, conversion logs in OneLake."""
        target = project_dir / "target"
        if self.mode != "no-artifacts":
            target.mkdir()
            (target / "manifest.json").write_text(json.dumps({"written_by": "build"}), encoding="utf-8")
            run_results = (
                "{"
                if self.mode == "bad-run-results"
                else json.dumps({"metadata": {"invocation_id": "11111111-2222-4333-8444-555555555555"}, "results": []})
            )
            (target / "run_results.json").write_text(run_results, encoding="utf-8")
        identity = "stale-execution" if self.mode == "stale" else variables["execution_id"]
        if self.mode not in ("no-artifacts", "test-fail"):
            self.harness.publish_tables(synthetic_tables(identity))
        failing = self.mode in ("test-fail", "no-artifacts")
        # The notebook's own expectation, so the fake cannot drift from it: dbt disables the fixture_totals test on
        # every date except the fixture date (tests/test_dbt_project.py ties EXPECTED_NODES to the real project).
        expected = self.harness.namespace["EXPECTED_NODES"]
        models = expected[("model", "success")]
        tests = expected[("test", "pass")] - int(variables["snapshot_date"] != self.harness.namespace["FIXTURE_DATE"])
        results = [self.node(f"model_{index}", "model", "success") for index in range(models)]
        results += [self.node(f"test_{index}", "test", "pass") for index in range(tests - int(failing))]
        results += [self.node("test_failing", "test", "fail", "Got 3 results")] if failing else []
        exception = RuntimeError("compilation failed") if self.mode == "no-artifacts" else None
        return SimpleNamespace(success=not failing, exception=exception, result=SimpleNamespace(results=results))

    def docs(self, project_dir: Path, target_path: str | None):
        """Without --target-path, dbt would overwrite project/target; the stand-in does the same."""
        target = Path(target_path) if target_path else project_dir / "target"
        if self.mode == "docs-fail":
            return SimpleNamespace(success=False, exception=RuntimeError("docs broke"), result=None)
        target.mkdir(exist_ok=True)
        (target / "manifest.json").write_text(json.dumps({"written_by": "docs"}), encoding="utf-8")
        (target / "catalog.json").write_text(json.dumps({"nodes": {}}), encoding="utf-8")
        return SimpleNamespace(success=True, exception=None, result=None)

    @staticmethod
    def node(name: str, kind: str, status: str, message: str | None = None):
        """One dbt RunResult-like item."""
        return SimpleNamespace(
            node=SimpleNamespace(name=name, resource_type=SimpleNamespace(value=kind)),
            status=SimpleNamespace(value=status),
            message=message,
        )


class FakeTable:
    """The PyIceberg Table surface read by verify_outputs."""

    def __init__(self, catalog: "FakeCatalog", identifier: tuple[str, str], data: pa.Table) -> None:
        self.catalog = catalog
        self.identifier = identifier
        self.data = data
        self.io = SimpleNamespace(properties=dict(catalog.harness.vended))
        self.metadata_location = catalog.harness.metadata_location(identifier)
        self.metadata = SimpleNamespace(table_uuid=uuid4())

    def location(self) -> str:
        """Polaris default location unless a test overrides it."""
        return self.catalog.harness.locations.get(
            self.identifier, f"s3://fabric-inventory-demo/iceberg/{self.identifier[0]}/{self.identifier[1]}"
        )

    def current_snapshot(self):
        """A committed snapshot."""
        return SimpleNamespace(snapshot_id=4242, timestamp_ms=int(time.time() * 1000))

    def schema(self):
        """dbt-polars writes every field optional."""
        return SimpleNamespace(fields=[SimpleNamespace(required=False) for _ in self.data.column_names])

    def scan(self, limit: int | None = None):
        """Bounded scan; the limit is recorded."""
        self.catalog.harness.scans.append((self.identifier, limit))
        return SimpleNamespace(to_arrow=lambda: self.data.slice(0, limit))


class FakeCatalog:
    """A PyIceberg REST catalog stand-in; each one holds its own bearer token, like a fresh OAuth exchange does."""

    def __init__(self, harness: "Harness", properties: dict) -> None:
        self.harness = harness
        self.properties = properties
        self.bearer = f"{BEARER_TOKEN}-{len(harness.catalogs)}"
        self._session = SimpleNamespace(headers={"Authorization": f"Bearer {self.bearer}"})

    def load_table(self, identifier: tuple[str, str]) -> FakeTable:
        """A table committed by the fake dbt build."""
        return FakeTable(self, identifier, self.harness.store[identifier])


class Harness:  # pylint: disable=too-many-instance-attributes
    """One notebook run: the namespace, the fakes, and everything they recorded."""

    def __init__(self, raw: dict[str, bytes], mount: Path, onelake_host: str = ONELAKE_HOST) -> None:
        self.workspace_id, self.lakehouse_id = str(uuid4()), str(uuid4())
        self.root = f"abfss://{self.workspace_id}@{onelake_host}/{self.lakehouse_id}"
        self.mount = mount
        self.fs = FakeFs()
        for name, data in raw.items():
            self.fs.files[f"{self.root}/Files/staging/{name}"] = data
        self.dbt = FakeDbt(self)
        self.store: dict[tuple[str, str], pa.Table] = {}
        self.locations: dict[tuple[str, str], str] = {}
        self.vended = dict(VENDED)
        self.scans: list[tuple] = []
        self.catalogs: list[FakeCatalog] = []
        self.delta_calls: list[dict] = []
        self.exits: list[str] = []
        self.secret = {
            "realm": "POLARIS",
            "catalog": "inventory_v2",
            "uri": PARAMETERS["POLARIS_URI"],
            "client_id": CLIENT_ID,
            "client_secret": CLIENT_SECRET,
            "scope": "PRINCIPAL_ROLE:fabric_writer",
        }
        self.writer = dict(WRITER)
        self.evidence = EvidenceServer(PARAMETERS["S3_ENDPOINT"], "fabric-inventory-demo")
        self.notebookutils = SimpleNamespace(
            fs=self.fs,
            conf=SimpleNamespace(get=lambda _key: f"https://{onelake_host}"),
            credentials=SimpleNamespace(getSecret=self.get_secret, getToken=lambda _audience: STORAGE_TOKEN),
            runtime=SimpleNamespace(
                context={"defaultLakehouseWorkspaceId": self.workspace_id, "defaultLakehouseId": self.lakehouse_id}
            ),
            session=SimpleNamespace(restartPython=lambda: None),
            notebook=SimpleNamespace(exit=self.exits.append),
        )
        self.namespace: dict = {"__name__": "inventory_polars_notebook", "notebookutils": self.notebookutils}

    def get_secret(self, _vault_url: str, name: str) -> str:
        """Key Vault: the run-evidence writer by its fixed name; any other name is the Polaris principal."""
        return json.dumps(self.writer if name == "run-evidence-writer" else self.secret)

    def metadata_location(self, identifier: tuple[str, str]) -> str:
        """Deterministic per table so the OneLake conversion log can name it."""
        return f"s3://fabric-inventory-demo/iceberg/{identifier[0]}/{identifier[1]}/metadata/00001-v.metadata.json"

    def publish_tables(self, tables: dict[tuple[str, str], pa.Table]) -> None:
        """Commit tables and let OneLake report their conversion."""
        self.store.update(tables)
        for identifier in tables:
            path = f"{self.root}/Tables/{identifier[0]}/{identifier[1]}/_delta_log/latest_conversion_log.txt"
            file_name = self.metadata_location(identifier).rsplit("/", 1)[-1]
            self.fs.files[path] = f"Latest metadata:   {file_name}\nStatus:   Succeeded\n".encode("utf-8")

    def deltalake(self) -> ModuleType:
        """deltalake.DeltaTable and QueryBuilder over the committed store."""
        harness = self

        class DeltaTable:
            """Records the path and storage options."""

            def __init__(self, path: str, storage_options: dict) -> None:
                self.path = path
                self.storage_options = storage_options

        class QueryBuilder:
            """Evaluates only the bounded COUNT(*) the notebook issues."""

            def __init__(self) -> None:
                self.tables = {}

            def register(self, name: str, table: DeltaTable) -> "QueryBuilder":
                """Register a table under a SQL name."""
                self.tables[name] = table
                return self

            def execute(self, sql: str):
                """Count rows of the registered table, honoring a LIMIT."""
                table = self.tables["t"]
                harness.delta_calls.append({"path": table.path, "options": table.storage_options, "sql": sql})
                schema, name = table.path.rsplit("/", 2)[-2:]
                rows = harness.store[(schema, name)].num_rows
                limit = re.search(r"LIMIT (\d+)", sql)
                count = min(rows, int(limit.group(1))) if limit else rows
                return SimpleNamespace(read_all=lambda: pa.table({"n": [count]}))

        module = ModuleType("deltalake")
        module.DeltaTable = DeltaTable
        module.QueryBuilder = QueryBuilder
        return module

    def load_catalog(self, name: str, **properties) -> FakeCatalog:
        """Replaces pyiceberg.catalog.load_catalog in the notebook namespace."""
        assert name == "polaris"
        catalog = FakeCatalog(self, properties)
        self.catalogs.append(catalog)
        return catalog

    def define(self, **parameters) -> dict:
        """Parameters cell, bound values, then every definition cell and the synthetic dbt-project payload."""
        execute(self.namespace, "parameters")
        self.namespace.update(PARAMETERS, PUBLIC_CA_PEM=public_ca(), **parameters)
        execute(self.namespace, *DEFINITIONS)
        self.namespace["load_catalog"] = self.load_catalog
        # The imports cell binds the real requests; Entra, STS and S3 are this run's EvidenceServer.
        self.namespace["requests"] = self.evidence
        self.evidence.bucket = self.namespace["S3_BUCKET"]
        self.evidence.region = self.namespace["S3_REGION"]
        self.namespace["LAKEHOUSE_MOUNT"] = self.mount
        execute(self.namespace, "dbt-project")
        encoded, digest = make_payload()
        self.namespace.update(DBT_PROJECT_ZIP_B64=encoded, DBT_PROJECT_SHA256=digest)
        return self.namespace

    def run(self, *cell_ids: str) -> dict:
        """Run cells in notebook order; the first raising cell propagates."""
        self.sync_mount()
        execute(self.namespace, *(cell_ids or RUN_CELLS))
        return self.namespace

    def sync_mount(self) -> None:
        """Mirror the staging shortcut into the mounted default-Lakehouse view the notebook lists."""
        staging = self.mount / "Files" / "staging"
        shutil.rmtree(staging, ignore_errors=True)
        staging.mkdir(parents=True)
        prefix = f"{self.root}/Files/staging/"
        for key, data in self.fs.files.items():
            if key.startswith(prefix) and "/" not in key[len(prefix) :]:
                (staging / key[len(prefix) :]).write_bytes(data)

    def published(self) -> dict[str, str]:
        """Uploaded OneLake files by path relative to the lakehouse root."""
        return {
            path.removeprefix(self.root + "/"): self.fs.files[path].decode("utf-8")
            for path, _ in self.fs.puts
            if path.startswith(self.root)
        }
