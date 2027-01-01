"""Execute the actual notebook cells against narrow local stand-ins for Spark, dbt, Fabric and Polaris.

Only the surfaces this notebook touches are stubbed. The Iceberg tables live in a real PyIceberg SqlCatalog over local
files, which is real PyIceberg/PyArrow commit and read code but NOT Polaris, S3, STS, Fabric, dbt-spark or the JVM.
The fake dbt runner models the dbt project only coarsely (package A owns and tests the real models); it exists so
that the notebook's own orchestration, verification and output handling run end to end.
"""

# pylint: disable=too-few-public-methods,too-many-instance-attributes

import ast
import base64
import csv
from datetime import date, datetime, timezone
import hashlib
import io
import json
import os
from pathlib import Path
import re
import sys
import tempfile
import threading
import time
from types import ModuleType, SimpleNamespace
from uuid import uuid4
import zipfile

import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
import requests

from scripts.build_inventory_raw_dumps import RAW_FIELDS, build
from scripts.polaris_targets import TABLES
from tests.evidence_support import WRITER, EvidenceServer
from tests.support import public_certificate

ROOT = Path(__file__).resolve().parents[2]
NOTEBOOK = ROOT / "fabric" / "notebooks" / "inventory_nb_000_medallion.ipynb"
PORTABLE = (
    "parameters",
    "imports",
    "contracts",
    "tls-credentials",
    "secrets-tools",
    "payload-tools",
    "raw-tools",
    "dbt-tools",
    "verify-tools",
)
# The flow after setup; "jvm-trust" is Scala, so the harness simulates its result view instead of running it.
FLOW = (
    "payload",
    "trust-bridge",
    "jvm-trust",
    "trust-check",
    "raw",
    "catalog",
    "build",
    "lineage",
    "publish",
    "verify",
    "onelake",
)
VENDED = {
    "s3.access-key-id": "vended-access",
    "s3.secret-access-key": "vended-secret",
    "s3.session-token": "vended-token",
}
CLIENT_ID = "synthetic-client-id-0001"
CLIENT_SECRET = "synthetic-client-secret-0002"
TOKEN = "synthetic-polaris-token-0003"
ONELAKE_HOST = "onelake.dfs.fabric.microsoft.com"
SNAPSHOT_KEYS = (
    "spark.sql.iceberg.snapshot-property.execution_id",
    "spark.sql.iceberg.snapshot-property.table_identifier",
)
MODELS = TABLES
LINEAGE_MODULE = """
import json
import pathlib

CALLS = []
# The parsed catalog.json the emitter would load from target_dir at call time, or None when absent.
CATALOGS = []


def openlineage_events(project_dir, target_dir, *, engine, catalog_uri, warehouse, raw_namespace, raw_root,
                       profiles_dir, target, producer="test"):
    CALLS.append(dict(project_dir=project_dir, target_dir=target_dir, engine=engine, catalog_uri=catalog_uri,
                      warehouse=warehouse, raw_namespace=raw_namespace, raw_root=raw_root,
                      profiles_dir=profiles_dir, target=target))
    catalog = pathlib.Path(target_dir) / "catalog.json"
    CATALOGS.append(json.loads(catalog.read_text(encoding="utf-8")) if catalog.is_file() else None)
    manifest = json.loads((pathlib.Path(target_dir) / "manifest.json").read_text(encoding="utf-8"))
    run_id = manifest["metadata"]["invocation_id"]
    return [{"eventType": "COMPLETE", "run": {"runId": run_id}, "job": {"namespace": "fabric-inventory-" + engine}}]
"""
# The real publisher travels in the payload, so the notebook's S3 copy runs its actual code against EvidenceServer.
RUN_EVIDENCE_MODULE = (ROOT / "lineage" / "run_evidence.py").read_text(encoding="utf-8")


def cells() -> dict[str, str]:
    """Read committed notebook code cells by id."""
    notebook = json.loads(NOTEBOOK.read_text(encoding="utf-8"))
    return {cell["id"]: "".join(cell["source"]) for cell in notebook["cells"] if cell["cell_type"] == "code"}


def contract(onelake_host: str = ONELAKE_HOST) -> dict:
    """Execute actual imports, constants and helper definitions without any cloud/setup cells."""
    namespace = {
        "__name__": "inventory_medallion_contract",
        "notebookutils": SimpleNamespace(conf=SimpleNamespace(get=lambda _key: f"https://{onelake_host}")),
    }
    execute(namespace, *PORTABLE)
    return namespace


def execute(namespace: dict, *cell_ids: str) -> None:
    """Execute notebook cells; the Scala cell is replaced by its simulated result view."""
    source = cells()
    for cell_id in cell_ids:
        if cell_id == "jvm-trust":
            simulate_jvm_trust(namespace)
            continue
        tree = ast.parse(source[cell_id], filename=cell_id)
        if cell_id == "setup":
            # The local adapter supplies only these unavailable pyspark bindings.
            tree.body = [node for node in tree.body if not isinstance(node, (ast.Import, ast.ImportFrom))]
        exec(compile(tree, cell_id, "exec"), namespace)  # pylint: disable=exec-used


def run_flow(namespace: dict, through: str = "onelake") -> None:
    """Execute the flow cells after setup, up to and including `through`."""
    execute(namespace, *FLOW[: FLOW.index(through) + 1])


def supplied_fixture() -> dict:
    """Load a fresh copy of the bundled synthetic snapshot."""
    return json.loads((ROOT / "data" / "inventory" / "source_snapshot.json").read_text(encoding="utf-8"))


def write_exports(folder: Path, exports: dict[str, list[dict]]) -> None:
    """Rewrite disposable raw fixtures for controlled experiments."""
    for name, rows in exports.items():
        with (folder / name).open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=RAW_FIELDS, lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)


TWO_CA_PEM = public_certificate() + public_certificate()


def payload_zip(members: dict[str, str]) -> tuple[str, str]:
    """Deterministic synthetic dbt project payload: (base64, sha256)."""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        for name in sorted(members):
            archive.writestr(zipfile.ZipInfo(name, (1980, 1, 1, 0, 0, 0)), members[name])
    data = buffer.getvalue()
    return base64.b64encode(data).decode("ascii"), hashlib.sha256(data).hexdigest()


def synthetic_members() -> dict[str, str]:
    """A minimal allowlisted project, a fake lineage module that records its calls and the real run_evidence."""
    return {
        "dbt/dbt_project.yml": "name: inventory\nprofile: inventory\n",
        "dbt/models/bronze/br_inventory_stock.sql": "select 1 as synthetic\n",
        "dbt/models/inventory.yml": "version: 2\n",
        "dbt/macros/spark_only.sql": "{% macro spark_only() %}{% endmacro %}\n",
        "dbt/tests/complete_inventory.sql": "select 1 where false\n",
        "lineage/inventory_lineage.py": LINEAGE_MODULE,
        "lineage/run_evidence.py": RUN_EVIDENCE_MODULE,
    }


class Row(dict):
    """Only the Spark row conversion used by the actual bounded collection helper."""

    def asDict(self) -> dict:  # pylint: disable=invalid-name
        """Retain the real API spelling."""
        return dict(self)


class Frame:
    """Tiny materialized row container, not a replacement Spark engine."""

    def __init__(self, rows: list[dict], columns: list[str], engine=None) -> None:
        self.rows, self.columns, self.engine = [Row(row) for row in rows], columns, engine

    def limit(self, count: int) -> "Frame":
        """Respect the notebook's actual collection bound."""
        return Frame(self.rows[:count], self.columns, self.engine)

    def collect(self) -> list[Row]:
        """Return only the requested local rows."""
        return self.rows

    def count(self) -> int:
        """Return the actual local cardinality."""
        return len(self.rows)

    def orderBy(self, *names: str) -> "Frame":  # pylint: disable=invalid-name
        """Apply the visible notebook ordering."""
        return Frame(sorted(self.rows, key=lambda row: tuple(row[name] for name in names)), self.columns, self.engine)

    def withColumn(self, name: str, expression: str) -> "Frame":  # pylint: disable=invalid-name
        """Expose filenames captured by the raw reader, never make up different paths."""
        assert name == "_source_file" and expression == "input_file_name()"
        return Frame(self.rows, self.columns + [name], self.engine)

    def createOrReplaceGlobalTempView(self, name: str) -> None:  # pylint: disable=invalid-name
        """Register the rows under global_temp.<name>."""
        assert re.fullmatch("[a-z_0-9]+", name)
        self.engine.views[name] = self


class StructField:
    """pyspark.sql.types.StructField stand-in."""

    def __init__(self, name: str, kind, nullable: bool) -> None:
        self.name, self.kind, self.nullable = name, kind, nullable


class StructType:
    """pyspark.sql.types.StructType stand-in."""

    def __init__(self, fields: list[StructField]) -> None:
        self.fields = fields


class StringType:
    """pyspark.sql.types.StringType stand-in."""


class Reader:
    """Read local CSV/text only when the notebook supplies an exactly mapped OneLake URI."""

    def __init__(self, engine: "FakeSpark") -> None:
        self.engine = engine
        self.options = {}
        self.ddl = None

    def schema(self, ddl: str) -> "Reader":
        """Capture the actual all-string raw Spark schema."""
        assert ddl == ", ".join(f"{name} string" for name in RAW_FIELDS)
        self.ddl = ddl
        return self

    def option(self, key: str, value: str) -> "Reader":
        """Retain actual reader options so tests cannot silently skip the parse policy."""
        self.options[key] = value
        return self

    def format(self, name: str) -> "Reader":
        """Only the OneLake Delta view of an Iceberg table shortcut."""
        assert name == "delta"
        self.options["format"] = name
        return self

    def load(self, uri: str) -> Frame:
        """Row count of the fake OneLake Delta view; never a local file read, never outside the cell's job group."""
        assert self.options == {"format": "delta"}
        assert self.engine.job_group() == FakeSpark.CELL_JOB_GROUP, "Delta read without the cell's Spark job group"
        return Frame([{} for _ in range(self.engine.onelake.row_count(uri))], [], self.engine)

    def text(self, uri: str, *, wholetext: bool) -> Frame:
        """The real notebook's exact-CSV validator sees actual local file contents."""
        assert wholetext is True
        text = self.engine.local_source(uri).read_text(encoding="utf-8")
        return Frame([{"value": text}], ["value"], self.engine)

    def csv(self, uris: list[str]) -> Frame:
        """CSV adapter only: actual Spark parser compatibility is a separate live gate."""
        assert self.ddl is not None
        assert self.options == {
            "header": "true",
            "enforceSchema": "false",
            "mode": "FAILFAST",
            "encoding": "UTF-8",
            "multiLine": "true",
            "quote": '"',
            "escape": '"',
            "ignoreLeadingWhiteSpace": "false",
            "ignoreTrailingWhiteSpace": "false",
            "nullValue": "\x00",
            "emptyValue": "",
        }
        rows = []
        for uri in uris:
            with self.engine.local_source(uri).open(encoding="utf-8", newline="") as stream:
                rows.extend(dict(row) | {"_source_file": uri} for row in csv.DictReader(stream, strict=True))
        return Frame(rows, list(RAW_FIELDS), self.engine)


_MISSING = object()


class FakeConf:
    """Session runtime configuration with a recorded history of every change."""

    def __init__(self) -> None:
        self.values, self.history = {}, []

    def set(self, key: str, value) -> None:
        """Spark stores runtime configuration as strings."""
        self.history.append(("set", key))
        self.values[key] = str(value)

    def unset(self, key: str) -> None:
        """Unsetting an absent key is not an error in Spark."""
        self.history.append(("unset", key))
        self.values.pop(key, None)

    def get(self, key: str, default=_MISSING):
        """Missing keys without a default raise, as in Spark."""
        if key in self.values:
            return self.values[key]
        if default is _MISSING:
            raise KeyError(key)
        return default


class JvmSession:
    """The Py4J chain spark._jsparkSession.sessionState().catalogManager().catalog(name).name()."""

    def __init__(self, conf: FakeConf) -> None:
        self.conf, self.loads, self.load_error = conf, [], None

    def equals(self, other) -> bool:
        """Py4J object identity."""
        return other is self

    def sessionState(self) -> "JvmSession":  # pylint: disable=invalid-name
        """Chain link."""
        return self

    def catalogManager(self) -> "JvmSession":  # pylint: disable=invalid-name
        """Chain link."""
        return self

    def catalog(self, name: str):
        """Record the configuration the catalog would read at load time."""
        self.loads.append((name, dict(self.conf.values)))
        if self.load_error is not None:
            raise self.load_error
        return SimpleNamespace(name=lambda: name)


class CatalogApi:
    """spark.catalog: current catalog and global temp view removal."""

    def __init__(self, engine: "FakeSpark") -> None:
        self.engine, self.current, self.history = engine, "spark_catalog", []

    def setCurrentCatalog(self, name: str) -> None:  # pylint: disable=invalid-name
        """Record catalog switches."""
        self.history.append(name)
        self.current = name

    def currentCatalog(self) -> str:  # pylint: disable=invalid-name
        """Current catalog name."""
        return self.current

    def dropGlobalTempView(self, name: str) -> bool:  # pylint: disable=invalid-name
        """Drop a global temp view."""
        return self.engine.views.pop(name, None) is not None


class FakeSpark:
    """Only the SparkSession surfaces the notebook uses."""

    CELL_JOB_GROUP = "notebook-cell"

    def __init__(self, folder: Path, source_uri: str) -> None:
        self.folder, self.source_uri = folder, source_uri
        self.conf = FakeConf()
        self._jsparkSession = JvmSession(self.conf)  # pylint: disable=invalid-name
        self.catalog = CatalogApi(self)
        self.views = {}
        self.onelake = None
        # Spark local properties are per thread: only the thread running the cell starts with its job group.
        self.local = threading.local()
        self.local.job_group = self.CELL_JOB_GROUP

    def job_group(self) -> str | None:
        """The calling thread's Spark job group."""
        return getattr(self.local, "job_group", None)

    def inheritable_thread_target(self, target):
        """pyspark.inheritable_thread_target: the target runs with the job group of the thread that wrapped it."""
        job_group = self.job_group()

        def wrapped(*args, **kwargs):
            self.local.job_group = job_group
            return target(*args, **kwargs)

        return wrapped

    @property
    def read(self) -> Reader:
        """A fresh reader, matching Spark's reader-builder lifecycle."""
        return Reader(self)

    def local_source(self, uri: str) -> Path:
        """No mount fallback, cloud calls, source writes or path escapes."""
        assert uri.startswith(self.source_uri + "/")
        name = uri.removeprefix(self.source_uri + "/")
        assert re.fullmatch(r"inventory_stock_[0-9]{8}_000000_00[12]\.csv", name)
        return self.folder / name

    def createDataFrame(self, rows: list, schema=None) -> Frame:  # pylint: disable=invalid-name
        """Explicit DDL string or StructType; tuple rows are zipped to the schema's columns."""
        if isinstance(schema, StructType):
            columns = [field.name for field in schema.fields]
        else:
            columns = [field.strip().split()[0] for field in schema.split(",")]
        materialized = [dict(zip(columns, row, strict=True)) if isinstance(row, tuple) else row for row in rows]
        assert all(set(row) == set(columns) for row in materialized)
        return Frame(materialized, columns, self)

    def table(self, name: str) -> Frame:
        """Only global temp views exist in this stand-in."""
        assert name.startswith("global_temp."), name
        return self.views[name.removeprefix("global_temp.")]


class FakeBuilder:
    """SparkSession.builder.enableHiveSupport().getOrCreate(), as dbt-spark's session method calls it."""

    def __init__(self, namespace: dict) -> None:
        self.namespace = namespace

    def enableHiveSupport(self) -> "FakeBuilder":  # pylint: disable=invalid-name
        """Chain link."""
        return self

    def getOrCreate(self):  # pylint: disable=invalid-name
        """The active session (a test may substitute another one)."""
        return self.namespace.get("dbt_session_override") or self.namespace["spark"]


class FakeFiles:
    """notebookutils.fs: Files/exports in memory, Tables via the fake OneLake, raw listing via the local folder."""

    def __init__(self, onelake: "FakeOneLake", listing) -> None:
        self.onelake, self.listing = onelake, listing
        self.files, self.folders, self.put_error = {}, set(), None

    @staticmethod
    def is_export(path: str) -> bool:
        """Lakehouse output paths."""
        return "/Files/exports/" in path

    def ls(self, uri: str) -> list:
        """Raw shortcut listing."""
        return self.listing(uri)

    def exists(self, path: str) -> bool:
        """Exports or table shortcuts."""
        if self.is_export(path):
            return path in self.files or path in self.folders
        return self.onelake.exists(path)

    def mkdirs(self, path: str) -> bool:
        """Folders under Files/exports only."""
        assert self.is_export(path), path
        self.folders.add(path)
        return True

    def put(self, path: str, text: str, overwrite: bool) -> bool:
        """Never overwrite; an injected error simulates a failed upload."""
        assert self.is_export(path) and isinstance(text, str), path
        assert path.rsplit("/", 1)[0] in self.folders, "Upload before its folder exists."
        assert overwrite is False, "Published outputs must never be uploaded with overwrite."
        if self.put_error is not None:
            raise self.put_error
        if path in self.files:
            raise FileExistsError(path)
        self.files[path] = text
        return True

    def head(self, path: str, max_bytes: int) -> str:
        """Conversion logs only."""
        return self.onelake.head(path, max_bytes)


class RecordingCatalog:
    """Independent verification client: a real local PyIceberg catalog plus fake Polaris-vended credentials."""

    def __init__(self, catalog: SqlCatalog, calls: list, vend) -> None:
        self.catalog, self.calls, self.vend = catalog, calls, vend

    def load_table(self, identifier: tuple):
        """Record each readback; vend credentials unless the test denies them."""
        self.calls.append(("read", ".".join(identifier)))
        table = self.catalog.load_table(identifier)
        if self.vend("load", ".".join(identifier)):
            table.io.properties.update(VENDED)
        return table

    def __getattr__(self, name: str):
        return getattr(self.catalog, name)


def _int(value: str) -> int | None:
    return int(value) if re.fullmatch(r"[+-]?[0-9]+", value.strip()) else None


def medallion(views: dict, variables: dict, schemas: dict) -> dict[str, list[dict]]:  # pylint: disable=too-many-locals
    """Coarse Python model of the dbt project, from the two global temp views."""
    day = date.fromisoformat(variables["snapshot_date"])
    loaded_at = datetime.now(timezone.utc).replace(microsecond=0)
    bronze = []
    for index, view in ((1, "stock_001"), (2, "stock_002")):
        uri = f"{variables['raw_uri_root']}/inventory_stock_{day.strftime('%Y%m%d')}_000000_{index:03d}.csv"
        for row in views[view].rows:
            bronze.append(
                {name: row[name] for name in RAW_FIELDS}
                | {
                    "_source_file": uri,
                    "_source_system": "inventory",
                    "_load_ts": loaded_at,
                    "_execution_id": variables["execution_id"],
                    "_batch_id": f"inventory_{day.strftime('%Y%m%d')}",
                }
            )
    rejected, valid = [], {}
    numbers = [name for name in schemas["inventory"] if name != "snapshot_date"]
    for row in bronze:
        typed = {name: _int(row[name]) for name in numbers}
        ok = all(value is not None and value >= 0 for value in typed.values()) and row["snapshot_date"] == str(day)
        ok = ok and 1 <= typed["site_id"] <= 6 and 1 <= typed["product_id"] <= 24
        if not ok:
            rejected.append(row | {"rejection_reason": "invalid_quantity"})
            continue
        record = typed | {"snapshot_date": day} | {name: row[name] for name in schemas["labels"]}
        valid[tuple(record[name] for name in schemas["silver"])] = record
    silver = sorted(valid.values(), key=lambda row: (row["site_id"], row["product_id"]))
    written_at = loaded_at
    proposals, sites = [], {}
    for row in silver:
        reorder = row["daily_demand_units"] * row["lead_time_days"] + row["safety_stock_units"]
        site = sites.setdefault(
            row["site_id"],
            {name: row[name] for name in ("snapshot_date_id", "snapshot_date", "site_id", "site_name", "region_name")}
            | {"inventory_pairs": 0, "on_hand_units": 0, "at_risk_pairs": 0, "proposed_units": 0},
        )
        site["inventory_pairs"] += 1
        site["on_hand_units"] += row["on_hand_units"]
        if row["on_hand_units"] < reorder:
            units = max(row["target_stock_units"] - row["on_hand_units"], 0)
            site["at_risk_pairs"] += 1
            site["proposed_units"] += units
            proposals.append(
                {name: row[name] for name in ("snapshot_date_id", "snapshot_date", "site_id", "product_id")}
                | {
                    "on_hand_units": row["on_hand_units"],
                    "reorder_point_units": reorder,
                    "target_stock_units": row["target_stock_units"],
                    "suggested_units": units,
                }
            )
    stamp = {"execution_id": variables["execution_id"], "written_at": written_at}
    return {
        "bronze/br_inventory_stock": bronze,
        "silver/audit_inventory_rejected": rejected,
        "silver/sl_inventory": silver,
        "gold/gd_agg_inventory_site": [site | stamp for site in sites.values()],
        "gold/gd_fct_replenishment": [row | stamp for row in proposals],
    }


def _option(args: list[str], name: str) -> str:
    return args[args.index(name) + 1]


class FakeDbtRunner:
    """dbtRunner stand-in: records invocations, writes tables to the local catalog and artifacts to the target path.

    Behavior is steered by namespace["dbt_faults"]:
      raise (exception raised by invoke), fail_node (unique_id of the first failing node; its message embeds a
      secret), no_artifacts, corrupt (artifact name written unparseable), manifest_secret, docs_fail, docs_secret.
    namespace["dbt_table_edits"] maps a table name to a pa.Table -> pa.Table edit applied before the write, and
    namespace["dbt_snapshot_edits"] maps "schema.table" to snapshot-summary overrides.
    """

    def __init__(self, namespace: dict) -> None:
        self.namespace = namespace

    def invoke(self, args: list[str]):
        """One in-process dbt invocation."""
        namespace = self.namespace
        namespace["dbt_invocations"].append({"args": list(args), "cwd": os.getcwd()})
        faults = namespace["dbt_faults"]
        if "raise" in faults:
            raise faults["raise"]
        target = Path(_option(args, "--target-path"))
        target.mkdir(parents=True, exist_ok=True)
        if args[:2] == ["docs", "generate"]:
            return self.docs(target, faults)
        assert args[0] == "build", args
        return self.build(args, target, faults)

    def docs(self, target: Path, faults: dict):
        """catalog.json plus a fresh manifest in the docs target path."""
        invocation = str(uuid4())
        (target / "manifest.json").write_text(json.dumps({"metadata": {"invocation_id": invocation}}), "utf-8")
        if faults.get("docs_fail"):
            # dbt docs generate can write catalog.json and still report failure (catalog query errors).
            (target / "catalog.json").write_text(json.dumps({"metadata": {"invocation_id": invocation}}), "utf-8")
            return SimpleNamespace(success=False, exception=RuntimeError(f"docs failed {TOKEN}"), result=None)
        catalog = {"metadata": {"invocation_id": invocation}, "nodes": {"model.inventory.sl_inventory": {}}}
        if faults.get("docs_secret"):
            catalog["metadata"]["env"] = {"token": TOKEN}
        (target / "catalog.json").write_text(json.dumps(catalog), "utf-8")
        return SimpleNamespace(success=True, exception=None, result=SimpleNamespace(results=[]))

    def build(self, args: list[str], target: Path, faults: dict):  # pylint: disable=too-many-locals
        """Five models then eight data tests, stopping the models at an injected failure."""
        namespace = self.namespace
        variables = json.loads(_option(args, "--vars"))
        schemas = {
            "inventory": namespace["INVENTORY_FIELDS"],
            "labels": namespace["LABEL_FIELDS"],
            "silver": namespace["SILVER_SCHEMA"].names,
        }
        tables = medallion(namespace["spark"].views, variables, schemas)
        results, failed = [], False
        for (schema, name), table_name in zip(MODELS, namespace["STAGES"], strict=True):
            unique_id = f"model.inventory.{name}"
            if failed:
                results.append((unique_id, "skipped", None))
                continue
            if faults.get("fail_node") == unique_id:
                failed = True
                results.append((unique_id, "error", f"Runtime Error for {CLIENT_ID}:{CLIENT_SECRET} at {TOKEN}"))
                continue
            conf = namespace["spark"].conf
            # The models' pre-hooks: snapshot properties stay in the session after dbt returns.
            conf.set(SNAPSHOT_KEYS[0], variables["execution_id"])
            conf.set(SNAPSHOT_KEYS[1], f"{schema}.{name}")
            properties = {key.rsplit(".", 1)[-1]: conf.get(key) for key in SNAPSHOT_KEYS}
            properties |= namespace["dbt_snapshot_edits"].get(f"{schema}.{name}", {})
            data = pa.Table.from_pylist(tables[table_name], schema=namespace["STAGES"][table_name][0])
            data = namespace["dbt_table_edits"].get(table_name, lambda value: value)(data)
            self.write(schema, name, data, properties)
            results.append((unique_id, "success", None))
        for index in range(8):
            results.append((f"test.inventory.t{index}", "skipped" if failed else "pass", None))
        invocation = str(uuid4())
        namespace["dbt_build_invocation"] = invocation
        if not faults.get("no_artifacts"):
            manifest = {"metadata": {"invocation_id": invocation}, "nodes": {uid: {} for uid, _, _ in results}}
            if faults.get("manifest_secret"):
                manifest["metadata"]["env"] = {"secret": CLIENT_SECRET}
            run_results = {
                "metadata": {"invocation_id": invocation},
                "results": [{"unique_id": uid, "status": status} for uid, status, _ in results],
            }
            for artifact, value in (("manifest.json", manifest), ("run_results.json", run_results)):
                text = "{" if faults.get("corrupt") == artifact else json.dumps(value)
                (target / artifact).write_text(text, encoding="utf-8")
        node_results = [
            SimpleNamespace(node=SimpleNamespace(unique_id=uid), status=SimpleNamespace(value=status), message=message)
            for uid, status, message in results
        ]
        return SimpleNamespace(success=not failed, exception=None, result=SimpleNamespace(results=node_results))

    def write(self, schema: str, name: str, data: pa.Table, properties: dict) -> None:
        """Replace the table in place at the Polaris-style default location, one snapshot carrying the summary."""
        catalog = self.namespace["local_catalog"]
        catalog.create_namespace_if_not_exists(schema)
        if catalog.table_exists((schema, name)):
            catalog.drop_table((schema, name))
        table = catalog.create_table(
            (schema, name),
            schema=data.schema,
            location=f"{self.namespace['local_iceberg_root']}/{schema}/{name}",
            properties=dict(self.namespace["TABLE_PROPERTIES"]),
        )
        table.append(data, snapshot_properties=properties)


class FakeClock:
    """Monotonic clock whose sleep advances time instantly, recording every requested pause."""

    def __init__(self) -> None:
        self.now, self.sleeps = 1000.0, []

    def monotonic(self) -> float:
        """Current fake monotonic time."""
        return self.now

    def sleep(self, seconds: float) -> None:
        """Advance without waiting."""
        assert seconds > 0
        self.sleeps.append(seconds)
        self.now += seconds


class FakeOneLake:
    """Table shortcuts whose virtual Delta log mirrors the local catalog unless a test overrides it.

    Overrides are keyed by Polaris identifier ("bronze.br_inventory_stock"): missing shortcuts, conversion-log text
    (None means the log does not exist yet; a callable receives the observation count), and Delta row counts.
    """

    def __init__(self, catalog: SqlCatalog, prefix: str) -> None:
        self.catalog, self.prefix = catalog, prefix
        self.missing, self.logs, self.rows, self.observations = set(), {}, {}, []

    def key(self, path: str) -> str:
        """Map a shortcut (or its conversion log) path to the Polaris identifier."""
        assert path.startswith(self.prefix), path
        parts = path.removeprefix(self.prefix).split("/")
        assert parts[0] in ("bronze", "silver", "gold") and re.fullmatch("[a-z_]+", parts[1]), path
        assert parts[2:] in ([], ["_delta_log", "latest_conversion_log.txt"]), path
        return f"{parts[0]}.{parts[1]}"

    def default_log(self, key: str) -> str:
        """Success-shaped log naming the committed metadata file."""
        location = self.catalog.load_table(tuple(key.split("."))).metadata_location
        return (
            "Status:             Succeeded\n"
            "Timestamp (UTC):    2026-01-01T00:00:00Z\n"
            f"Latest Metadata:    {location.rsplit('/', 1)[-1]}\n"
        )

    def log(self, key: str) -> str | None:
        """Current conversion-log text."""
        value = self.logs.get(key, self.default_log)
        return value(key) if callable(value) else value

    def exists(self, path: str) -> bool:
        """Shortcut folder or conversion log."""
        key = self.key(path)
        if key in self.missing:
            return False
        if path.endswith("latest_conversion_log.txt"):
            self.observations.append(key)
            return self.log(key) is not None
        return True

    def head(self, path: str, max_bytes: int) -> str:
        """Bounded text read of the conversion log only."""
        assert path.endswith("/_delta_log/latest_conversion_log.txt") and 0 < max_bytes <= 65536
        return self.log(self.key(path))[:max_bytes]

    def row_count(self, path: str) -> int:
        """Delta-view cardinality of a shortcut folder."""
        key = self.key(path)
        assert not path.endswith(".txt") and key not in self.missing
        if key in self.rows:
            return self.rows[key]
        return len(self.catalog.load_table(tuple(key.split("."))).scan().to_arrow())


def local_catalog(root: Path, warehouse: str) -> SqlCatalog:
    """A disposable file-backed SQLite catalog; callers dispose its engine."""
    return SqlCatalog("local", uri=f"sqlite:///{(root / 'catalog.db').resolve().as_posix()}", warehouse=warehouse)


def principal(**changes) -> dict:
    """Synthetic Polaris principal; every secret value is a test literal."""
    return {
        "realm": "default-realm",
        "catalog": "inventory_v2",
        "uri": "https://polaris.local.test:8181/api/catalog",
        "client_id": CLIENT_ID,
        "client_secret": CLIENT_SECRET,
        "scope": "PRINCIPAL_ROLE:inventory_writer",
    } | changes


def simulate_jvm_trust(namespace: dict) -> None:
    """Result view of the Scala jvm-trust cell, computed from the PEM it would read; tests can override rows."""
    spark = namespace["spark"]
    pem = spark.conf.get("spark.inventory.public_ca_pem", None)
    if pem is None:
        pem = spark.table("global_temp.inventory_public_ca").rows[0]["pem"]
    fingerprints = namespace["ca_fingerprints"](pem)
    rows = {
        "ca_sha256": ",".join(fingerprints),
        "ca_count": str(len(fingerprints)),
        "session_anchors": "140",
        "anchors": str(140 + len(fingerprints)),
        "installed": "OK",
    } | namespace["jvm_trust_overrides"]
    frame = spark.createDataFrame(list(rows.items()), "check string, value string")
    frame.createOrReplaceGlobalTempView("inventory_jvm_trust")


class FakeResponse:
    """requests.Response stand-in for the Polaris OAuth token call."""

    def __init__(self, status_code: int, body) -> None:
        self.status_code, self.body = status_code, body

    def json(self):
        """Body or a decode error."""
        if isinstance(self.body, Exception):
            raise self.body
        return self.body


def notebook_run(  # pylint: disable=too-many-locals,too-many-statements
    root: Path, transform=None, onelake_host: str = ONELAKE_HOST
) -> dict:
    """Configure actual cells with strict local-only IO mappings and run setup; the fixture disposes resources."""
    namespace = contract(onelake_host)
    source = root / "s.json"
    source.write_text(json.dumps(supplied_fixture()), encoding="utf-8")
    raw_folder, output = root / "r", root / "o"
    manifest = build(source, raw_folder)
    (raw_folder / "manifest.json").unlink()  # Parent seeds only the two CSVs, not this local manifest.
    exports = {}
    for item in manifest["files"]:
        with (raw_folder / item["name"]).open(encoding="utf-8", newline="") as stream:
            exports[item["name"]] = list(csv.DictReader(stream))
    if transform:
        transform(exports)
        write_exports(raw_folder, exports)
    workspace_id, lakehouse_id, execution_id = (str(uuid4()) for _ in range(3))
    zip_b64, zip_sha = payload_zip(synthetic_members())
    namespace.update(
        WORKSPACE_ID=workspace_id,
        LAKEHOUSE_ID=lakehouse_id,
        EXECUTION_ID=execution_id,
        S3_BUCKET="inventory-test-store",
        KEY_VAULT_URL="https://local-test.vault.azure.net",
        S3_ENDPOINT="https://private.example.test:9000",
        S3_REGION="us-east-1",
        POLARIS_URI="https://polaris.local.test:8181/api/catalog",
        POLARIS_CATALOG="inventory_v2",
        POLARIS_SECRET_NAME="polaris-fabric-principal",
        PUBLIC_CA_PEM=TWO_CA_PEM,
        DBT_PROJECT_ZIP_B64=zip_b64,
        DBT_PROJECT_SHA256=zip_sha,
        display=lambda frame: frame,
        F=SimpleNamespace(input_file_name=lambda: "input_file_name()"),
        SparkSession=SimpleNamespace(builder=FakeBuilder(namespace)),
        StructType=StructType,
        StructField=StructField,
        StringType=StringType,
    )
    source_uri = namespace["source_path"](workspace_id, lakehouse_id, namespace["RAW_SHORTCUT_PATH"])
    namespace["spark"] = FakeSpark(raw_folder, source_uri)
    namespace["inheritable_thread_target"] = namespace["spark"].inheritable_thread_target
    calls, exits, posts = [], [], []
    output.mkdir()
    iceberg_root = f"{output.resolve().as_posix()}/{namespace['ICEBERG_PREFIX']}"
    catalog = local_catalog(root, iceberg_root)

    def local_list(uri: str) -> list:
        assert uri == source_uri
        return [
            SimpleNamespace(
                name=path.name,
                path=f"{source_uri}/{path.name}",
                size=path.stat().st_size,
                isDir=path.is_dir(),
                isFile=path.is_file(),
            )
            for path in raw_folder.iterdir()
        ]

    def current_vend(action, key):
        # Resolved per call so tests can replace namespace["vend"] after setup.
        return namespace["vend"](action, key)

    def fake_post(url, **kwargs):
        if namespace["evidence"].handles(url):
            return namespace["evidence"].post(url, **kwargs)
        posts.append((url, kwargs))
        return namespace["oauth_response"]()

    def mkdtemp(prefix: str, dir: str | None = None) -> str:  # pylint: disable=redefined-builtin
        return tempfile.mkdtemp(prefix=prefix, dir=dir or root)

    clock = FakeClock()
    onelake = FakeOneLake(catalog, f"abfss://{workspace_id}@{onelake_host}/{lakehouse_id}/Tables/")
    namespace["spark"].onelake = onelake
    files = FakeFiles(onelake, local_list)
    bundle = root / "ca.pem"
    bundle.write_text(TWO_CA_PEM, encoding="ascii")
    evidence = EvidenceServer(namespace["S3_ENDPOINT"], namespace["S3_BUCKET"], namespace["S3_REGION"])

    namespace.update(
        open_catalog=lambda: RecordingCatalog(catalog, calls, current_vend),
        polaris_credentials=lambda: dict(namespace["principal"]),
        principal=principal(),
        configure_tls=lambda _public: str(bundle),
        requests=SimpleNamespace(post=fake_post, put=evidence.put, RequestException=requests.RequestException),
        oauth_response=lambda: FakeResponse(200, {"access_token": TOKEN, "token_type": "bearer"}),
        evidence=evidence,
        key_vault={"run-evidence-writer": json.dumps(WRITER)},
        tempfile=SimpleNamespace(mkdtemp=mkdtemp),
        notebookutils=SimpleNamespace(
            fs=files,
            notebook=SimpleNamespace(exit=exits.append),
            conf=SimpleNamespace(get=lambda _key: f"https://{onelake_host}"),
            # Polaris credentials come from polaris_credentials above; Key Vault serves only the evidence writer.
            credentials=SimpleNamespace(getSecret=lambda _vault, name: namespace["key_vault"][name]),
            runtime=SimpleNamespace(
                context={"defaultLakehouseWorkspaceId": workspace_id, "defaultLakehouseId": lakehouse_id}
            ),
        ),
        vend=lambda _action, _key: True,
        time=SimpleNamespace(time_ns=time.time_ns, monotonic=clock.monotonic, sleep=clock.sleep),
        jvm_trust_overrides={},
        dbt_faults={},
        dbt_table_edits={},
        dbt_snapshot_edits={},
        dbt_invocations=[],
        clock=clock,
        onelake=onelake,
        files=files,
        calls=calls,
        exits=exits,
        posts=posts,
        raw_folder=raw_folder,
        scratch_root=root,
        local_output=output,
        local_iceberg_root=iceberg_root,
        local_catalog=catalog,
    )
    run_setup(namespace)
    return namespace


def run_setup(namespace: dict) -> None:
    """Execute the actual setup cell, then point the computed s3:// Iceberg root at the local output folder."""
    execute(namespace, "setup")
    namespace["iceberg_root"] = namespace["local_iceberg_root"]


def fake_dbt_module(holder: dict) -> dict[str, ModuleType]:
    """dbt.cli.main whose dbtRunner drives the most recently created notebook run."""
    main = ModuleType("dbt.cli.main")
    main.dbtRunner = lambda: FakeDbtRunner(holder["namespace"])
    return {"dbt": ModuleType("dbt"), "dbt.cli": ModuleType("dbt.cli"), "dbt.cli.main": main}


def fake_protobuf_modules() -> dict[str, ModuleType]:
    """The protobuf and dbt-common names the notebook's runtime check imports; by default the event parses."""
    names = (
        "google.protobuf.json_format",
        "google.protobuf.internal.api_implementation",
        "dbt_common.events.types_pb2",
    )
    modules = {}
    for name in names:
        parts = name.split(".")
        for depth in range(1, len(parts) + 1):
            modules.setdefault(".".join(parts[:depth]), ModuleType(".".join(parts[:depth])))
    for name, module in modules.items():
        if "." in name:
            parent, child = name.rsplit(".", 1)
            setattr(modules[parent], child, module)
    modules["google.protobuf.json_format"].ParseDict = lambda _data, message: message
    modules["google.protobuf.internal.api_implementation"].Type = lambda: "python"
    modules["dbt_common.events.types_pb2"].Note = type("Note", (), {})
    return modules


def cleanup_modules(root: Path) -> None:
    """Forget the extracted payload modules and their sys.path entry."""
    sys.modules.pop("inventory_lineage", None)
    sys.modules.pop("run_evidence", None)
    sys.path[:] = [entry for entry in sys.path if not entry.startswith(str(root))]
