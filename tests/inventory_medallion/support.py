"""Execute the actual notebook through narrow SQLite/CSV adapters and a real local PyIceberg catalog."""

# Only the Spark surfaces used by this notebook are adapted. The PyIceberg SqlCatalog over local files is real
# PyIceberg/PyArrow commit and read code, but it is NOT the Polaris REST catalog, S3, STS or Fabric.
# pylint: disable=too-few-public-methods

import ast
import csv
from datetime import date, datetime
import json
import os
from pathlib import Path
import re
import sqlite3
import time
from types import SimpleNamespace
from uuid import uuid4

from pyiceberg.catalog.sql import SqlCatalog

from scripts.build_inventory_raw_dumps import RAW_FIELDS, build

ROOT = Path(__file__).resolve().parents[2]
NOTEBOOK = ROOT / "fabric" / "notebooks" / "inventory_nb_000_medallion.ipynb"
PORTABLE = ("parameters", "imports", "contracts", "tls-credentials", "persistence-tools", "raw-tools")
RECORDING = ("raw", "bronze", "silver", "gold", "verify", "onelake")
VENDED = {
    "s3.access-key-id": "vended-access",
    "s3.secret-access-key": "vended-secret",
    "s3.session-token": "vended-token",
}


def cells() -> dict[str, str]:
    """Read committed notebook code; explicit test-only mutations can alter it in memory."""
    notebook = json.loads(NOTEBOOK.read_text(encoding="utf-8"))
    source = {cell["id"]: "".join(cell["source"]) for cell in notebook["cells"] if cell["cell_type"] == "code"}
    mutation = os.environ.get("INVENTORY_MEDALLION_MUTATION", "")
    if mutation:
        edits = {
            "incomplete-domain": (
                "silver",
                "if silver_count != MAX_INVENTORY_ROWS:",
                "if silver_count > MAX_INVENTORY_ROWS:",
            ),
            "threshold-equality": ("gold", "on_hand_units < daily_demand_units", "on_hand_units <= daily_demand_units"),
            "site-key-swap": (
                "gold",
                "SELECT snapshot_date_id, snapshot_date, site_id, site_name, region_name,",
                "SELECT snapshot_date_id, snapshot_date, 7 - site_id AS site_id, site_name, region_name,",
            ),
            "bronze-bypass": (
                "bronze",
                'bronze.createOrReplaceTempView("bronze_stock")',
                'spark_frame(bronze_input).createOrReplaceTempView("bronze_stock")',
            ),
            "silver-bypass": (
                "silver",
                'silver.createOrReplaceTempView("silver_inventory")',
                'silver_candidate.createOrReplaceTempView("silver_inventory")',
            ),
        }
        cell_id, before, after = edits[mutation]
        expected_matches = 3 if mutation == "threshold-equality" else 1
        assert source[cell_id].count(before) == expected_matches, "Mutation target drifted; not a killed mutation."
        source[cell_id] = source[cell_id].replace(before, after)
    return source


def contract() -> dict:
    """Execute actual imports, constants and helper definitions without any cloud/setup cells."""
    namespace = {
        "__name__": "inventory_medallion_contract",
        "notebookutils": SimpleNamespace(
            conf=SimpleNamespace(get=lambda _key: "https://onelake.dfs.fabric.microsoft.com")
        ),
    }
    execute(namespace, *PORTABLE)
    return namespace


def execute(namespace: dict, *cell_ids: str) -> None:
    """Execute the notebook artifact; no duplicated processing implementation."""
    source = cells()
    for cell_id in cell_ids:
        tree = ast.parse(source[cell_id], filename=cell_id)
        if cell_id == "setup":
            # The local adapter supplies only these unavailable Fabric/Spark bindings.
            tree.body = [node for node in tree.body if not isinstance(node, (ast.Import, ast.ImportFrom))]
        exec(compile(tree, cell_id, "exec"), namespace)  # pylint: disable=exec-used


def supplied_fixture() -> dict:
    """Load a fresh copy of the bundled synthetic snapshot."""
    return json.loads((ROOT / "data" / "inventory" / "source_snapshot.json").read_text(encoding="utf-8"))


def write_exports(folder: Path, exports: dict[str, list[dict]]) -> None:
    """Rewrite disposable raw fixtures for controlled experiments, not for notebook operation."""
    for name, rows in exports.items():
        with (folder / name).open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=RAW_FIELDS, lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)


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

    def createOrReplaceTempView(self, name: str) -> None:  # pylint: disable=invalid-name
        """Register real prior-stage rows into the SQLite SQL adapter."""
        assert re.fullmatch("[a-z_]+", name)
        self.engine.execute(f"DROP TABLE IF EXISTS {name}")
        fields = []
        for column in self.columns:
            value = next((row[column] for row in self.rows if row[column] is not None), None)
            fields.append(f"{column} {'INTEGER' if isinstance(value, int) else 'TEXT'}")
        self.engine.execute(f"CREATE TABLE {name} ({', '.join(fields)})")
        self.engine.executemany(
            f"INSERT INTO {name} VALUES ({','.join('?' for _ in self.columns)})",
            [
                [
                    row[name].isoformat() if isinstance(row[name], (date, datetime)) else row[name]
                    for name in self.columns
                ]
                for row in self.rows
            ],
        )


class Reader:
    """Read local CSV/text only when the notebook supplies an exactly mapped OneLake URI."""

    def __init__(self, engine: "SqlAdapter") -> None:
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
        """Row count of the fake OneLake Delta view; never a local file read."""
        assert self.options == {"format": "delta"}
        return Frame([{} for _ in range(self.engine.onelake.row_count(uri))], [], self.engine.connection)

    def text(self, uri: str, *, wholetext: bool) -> Frame:
        """The real notebook's exact-CSV validator sees actual local file contents."""
        assert wholetext is True
        text = self.engine.local_source(uri).read_text(encoding="utf-8")
        return Frame([{"value": text}], ["value"], self.engine.connection)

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
        return Frame(rows, list(RAW_FIELDS), self.engine.connection)


def _try_bigint(value: str | None) -> int | None:
    if value is None or not re.fullmatch(r"[+-]?[0-9]+", value):
        return None
    result = int(value)
    return result if -(2**63) <= result < 2**63 else None


def _try_date(value: str | None) -> str | None:
    try:
        return date.fromisoformat(value).isoformat() if value is not None else None
    except ValueError:
        return None


class SqlAdapter:
    """Execute actual notebook SQL using SQLite, translating only TRY_CAST and RLIKE syntax."""

    def __init__(self, folder: Path, source_uri: str) -> None:
        self.folder, self.source_uri = folder, source_uri
        self.connection = sqlite3.connect(":memory:")
        self.connection.row_factory = sqlite3.Row
        self.connection.create_function("greatest", 2, max)
        self.connection.create_function("try_bigint", 1, _try_bigint)
        self.connection.create_function("try_date", 1, _try_date)
        self.connection.create_function(
            "regexp", 2, lambda pattern, value: None if value is None else bool(re.search(pattern, value))
        )
        self.conf = SimpleNamespace(set=lambda _key, _value: None)
        self.onelake = None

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

    def createDataFrame(self, rows: list[dict], *, schema: str) -> Frame:  # pylint: disable=invalid-name
        """Require explicit schema, including for typed empty results and UTC-naive timestamps."""
        columns = [field.strip().split()[0] for field in schema.split(",")]
        assert all(set(row) == set(columns) for row in rows)
        return Frame(rows, columns, self.connection)

    def sql(self, query: str) -> Frame:
        """Keep the actual business expressions, predicates, DISTINCT, joins and GROUP BY intact."""
        query = re.sub(r"try_cast\(trim\((\w+)\) AS BIGINT\)", r"try_bigint(trim(\1))", query)
        query = re.sub(r"try_cast\(trim\((\w+)\) AS DATE\)", r"try_date(trim(\1))", query)
        query = query.replace(" RLIKE ", " REGEXP ")
        cursor = self.connection.execute(query)
        columns = [column[0] for column in cursor.description]
        rows = [dict(row) for row in cursor]
        for row in rows:
            for name, value in row.items():
                if value is not None and name == "n_snapshot_date":
                    row[name] = date.fromisoformat(value)
                elif value is not None and name == "snapshot_date" and isinstance(value, str):
                    # Raw has numeric-string site_id; typed Silver has actual integer site_id.
                    if isinstance(row.get("site_id"), int):
                        row[name] = date.fromisoformat(value)
                elif value is not None and name in ("_load_ts", "written_at"):
                    row[name] = datetime.fromisoformat(value)
        return Frame(rows, columns, self.connection)


class RecordingCatalog:
    """Delegate to a real local PyIceberg catalog while recording and bounding every table write/read.

    Like Polaris with X-Iceberg-Access-Delegation, it places fake vended S3 credentials into each table's FileIO
    properties unless the test's vend(action, identifier) policy denies them.
    """

    def __init__(self, catalog: SqlCatalog, calls: list, root: str, vend) -> None:
        self.catalog, self.calls, self.root, self.vend = catalog, calls, root, vend

    def create_table_transaction(self, identifier: tuple, **kwargs):
        """Only the five fixed identifiers, under the local Iceberg root, with explicit table properties."""
        self.calls.append(("write", ".".join(identifier)))
        assert set(kwargs) == {"schema", "location", "properties"}
        assert kwargs["location"] == f"{self.root}/{'/'.join(identifier)}", "No arbitrary table locations."
        transaction = self.catalog.create_table_transaction(identifier, **kwargs)
        if self.vend("create", ".".join(identifier)):
            transaction._table.io.properties.update(VENDED)  # pylint: disable=protected-access
        return transaction

    def load_table(self, identifier: tuple):
        """Record each actual readback."""
        self.calls.append(("read", ".".join(identifier)))
        table = self.catalog.load_table(identifier)
        if self.vend("load", ".".join(identifier)):
            table.io.properties.update(VENDED)
        return table

    def __getattr__(self, name: str):
        return getattr(self.catalog, name)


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


def run_setup(namespace: dict) -> None:
    """Execute the actual setup cell, then point the computed s3:// Iceberg root at the local output folder."""
    execute(namespace, "setup")
    namespace["iceberg_root"] = namespace["local_iceberg_root"]


def notebook_run(root: Path, transform=None) -> dict:  # pylint: disable=too-many-locals
    """Configure actual cells and strict local-only IO mappings; callers close the SQL connection."""
    namespace = contract()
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
        display=lambda frame: frame,
        F=SimpleNamespace(input_file_name=lambda: "input_file_name()"),
    )
    source_uri = namespace["source_path"](workspace_id, lakehouse_id, namespace["RAW_SHORTCUT_PATH"])
    namespace["spark"] = SqlAdapter(raw_folder, source_uri)
    calls, exits = [], []
    output.mkdir()
    iceberg_root = f"{output.resolve().as_posix()}/{namespace['ICEBERG_PREFIX']}"
    catalog = local_catalog(root, iceberg_root)

    def no_credentials():
        raise AssertionError("Local runs never resolve Key Vault credentials.")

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

    catalogs = []

    def current_vend(action, key):
        # Resolved per call so tests can replace namespace["vend"] after setup.
        return namespace["vend"](action, key)

    def open_local_catalog():
        local = catalog if not catalogs else local_catalog(root, iceberg_root)
        catalogs.append(local)
        return RecordingCatalog(local, calls, iceberg_root, current_vend)

    clock = FakeClock()
    onelake = FakeOneLake(catalog, f"abfss://{workspace_id}@onelake.dfs.fabric.microsoft.com/{lakehouse_id}/Tables/")
    namespace["spark"].onelake = onelake

    namespace.update(
        open_catalog=open_local_catalog,
        polaris_credentials=no_credentials,
        configure_tls=lambda _public: None,
        notebookutils=SimpleNamespace(
            fs=SimpleNamespace(ls=local_list, exists=onelake.exists, head=onelake.head),
            notebook=SimpleNamespace(exit=exits.append),
            conf=SimpleNamespace(get=lambda _key: "https://onelake.dfs.fabric.microsoft.com"),
            runtime=SimpleNamespace(
                context={"defaultLakehouseWorkspaceId": workspace_id, "defaultLakehouseId": lakehouse_id}
            ),
        ),
        vend=lambda _action, _key: True,
        time=SimpleNamespace(time_ns=time.time_ns, monotonic=clock.monotonic, sleep=clock.sleep),
        clock=clock,
        onelake=onelake,
        calls=calls,
        exits=exits,
        raw_folder=raw_folder,
        local_output=output,
        local_iceberg_root=iceberg_root,
        local_catalog=catalog,
        local_catalogs=catalogs,
    )
    run_setup(namespace)
    return namespace
