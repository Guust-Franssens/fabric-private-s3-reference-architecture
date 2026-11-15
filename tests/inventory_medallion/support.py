"""Execute the actual notebook through a narrow SQLite/CSV adapter and real local Delta-rs."""

# Only the Spark surfaces used by this notebook are adapted. No JVM or S3 emulation is claimed.
# pylint: disable=too-few-public-methods

import ast
import csv
from datetime import date, datetime
import json
import os
from pathlib import Path
import re
import sqlite3
from types import SimpleNamespace
from uuid import uuid4

from deltalake import DeltaTable, write_deltalake
from deltalake.fs import DeltaStorageHandler

from scripts.build_inventory_raw_dumps import RAW_FIELDS, build

ROOT = Path(__file__).resolve().parents[2]
NOTEBOOK = ROOT / "fabric" / "notebooks" / "inventory_nb_000_medallion.ipynb"
PORTABLE = ("parameters", "imports", "contracts", "tls-credentials", "persistence-tools", "raw-tools")
RECORDING = ("raw", "bronze", "silver", "gold", "verify")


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
        S3_SECRET_NAME="local-test-reference",
        display=lambda frame: frame,
        F=SimpleNamespace(input_file_name=lambda: "input_file_name()"),
    )
    source_uri = namespace["source_path"](workspace_id, lakehouse_id, namespace["RAW_SHORTCUT_PATH"])
    run_uri = namespace["output_path"](namespace["S3_BUCKET"], namespace["OUTPUT_PREFIX"], execution_id)
    namespace["spark"] = SqlAdapter(raw_folder, source_uri)
    calls, exits = [], []

    def local_table(uri: str) -> Path:
        assert uri.startswith(run_uri + "/"), "No source or other-run writes."
        table_name = uri.removeprefix(run_uri + "/")
        assert table_name in namespace["STAGES"], "No arbitrary table paths."
        return output.joinpath(*table_name.split("/"))

    def local_write(uri: str, data, **kwargs) -> None:
        calls.append(("write", uri))
        assert kwargs["mode"] == "error" and kwargs["storage_options"] == {}
        assert kwargs["commit_properties"].max_commit_retries == 0
        write_deltalake(local_table(uri), data, **kwargs)

    def local_read(uri: str, **kwargs) -> DeltaTable:
        calls.append(("read", uri))
        assert kwargs["storage_options"] == {}
        return DeltaTable(local_table(uri), **kwargs)

    def local_filesystem(uri: str, *, options: dict) -> DeltaStorageHandler:
        assert uri == run_uri and options == {}
        calls.append(("list", uri))
        output.mkdir(exist_ok=True)
        return DeltaStorageHandler(str(output.resolve()), options=options)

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

    namespace.update(
        write_deltalake=local_write,
        DeltaTable=local_read,
        DeltaStorageHandler=local_filesystem,
        s3_storage_options=lambda: {},
        configure_tls=lambda _public: None,
        notebookutils=SimpleNamespace(
            fs=SimpleNamespace(ls=local_list),
            notebook=SimpleNamespace(exit=exits.append),
            conf=SimpleNamespace(get=lambda _key: "https://onelake.dfs.fabric.microsoft.com"),
            runtime=SimpleNamespace(
                context={"defaultLakehouseWorkspaceId": workspace_id, "defaultLakehouseId": lakehouse_id}
            ),
        ),
        calls=calls,
        exits=exits,
        raw_folder=raw_folder,
        local_output=output,
    )
    execute(namespace, "setup")
    return namespace
