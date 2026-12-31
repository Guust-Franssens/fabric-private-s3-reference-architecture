"""Check the dbt payload generator on a synthetic project and synthetic notebooks."""

from __future__ import annotations

import base64
import hashlib
import io
import json
from pathlib import Path
import zipfile

import pytest

from scripts import sync_dbt_payload as sync

PROJECT_FILES = {
    "dbt/dbt_project.yml": "name: inventory\n",
    "dbt/models/inventory.yml": "version: 2\n",
    "dbt/models/bronze/br_inventory_stock.sql": "select 1 as one\n",
    "dbt/macros/naming.sql": "{% macro x() %}{% endmacro %}\n",
    "dbt/tests/complete_inventory.sql": "select 1 where false\n",
    "lineage/inventory_lineage.py": "EMITTER = True\n",
    "lineage/run_evidence.py": "PUBLISHER = True\n",
}
PLACEHOLDER = f'{sync.HEADER}\n{sync.ZIP_NAME} = ""\n{sync.SHA_NAME} = ""\n'


def notebook(source: str) -> dict:
    """A minimal notebook with a dbt-project cell holding the given source."""
    cells = [
        {"cell_type": "markdown", "id": "overview", "metadata": {}, "source": ["# Synthetic\n"]},
        {
            "cell_type": "code",
            "execution_count": 3,
            "id": sync.CELL_ID,
            "metadata": {},
            "outputs": [{"output_type": "stream", "name": "stdout", "text": ["stale\n"]}],
            "source": source.splitlines(keepends=True),
        },
        {"cell_type": "code", "execution_count": None, "id": "run", "metadata": {}, "outputs": [], "source": ["x = 1"]},
    ]
    return {"cells": cells, "metadata": {}, "nbformat": 4, "nbformat_minor": 5}


@pytest.fixture(name="root")
def _root(tmp_path: Path) -> Path:
    for name, text in PROJECT_FILES.items():
        path = tmp_path / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(text.encode("utf-8"))
    (tmp_path / "lineage" / "not_shipped.py").write_text("SECRET = 1\n", encoding="utf-8")
    for name in sync.NOTEBOOKS:
        path = tmp_path / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(notebook(PLACEHOLDER), indent=1), encoding="utf-8")
    return tmp_path


def cell(root: Path, name=sync.NOTEBOOKS[0]) -> dict:
    """The dbt-project cell of a notebook under the synthetic root."""
    cells = json.loads((root / name).read_text(encoding="utf-8"))["cells"]
    return next(item for item in cells if item["id"] == sync.CELL_ID)


def payload(root: Path) -> tuple[bytes, str]:
    """The decoded zip bytes and the sha256 embedded in a notebook."""
    encoded, digest = sync.read_cell("".join(cell(root)["source"]))
    return base64.b64decode(encoded), digest


def test_check_rejects_the_placeholder_and_passes_after_a_sync(root: Path, capsys) -> None:
    """--check fails on the placeholder and passes once synced."""
    assert sync.main(["--check"], root) == 1
    assert "placeholder" in capsys.readouterr().err
    assert sync.main([], root) == 0
    assert sync.main(["--check"], root) == 0
    for name in sync.NOTEBOOKS:
        written = json.loads((root / name).read_text(encoding="utf-8"))
        assert [item["id"] for item in written["cells"]] == ["overview", sync.CELL_ID, "run"]
        assert written["cells"][2]["source"] == ["x = 1"]
        assert cell(root, name)["outputs"] == [] and cell(root, name)["execution_count"] is None


def test_payload_holds_exactly_the_allowlisted_files(root: Path) -> None:
    """The zip holds the allowlisted files with fixed metadata."""
    sync.main([], root)
    data, digest = payload(root)
    assert hashlib.sha256(data).hexdigest() == digest
    source = "".join(cell(root)["source"])
    assert source == sync.cell_source(data)
    assert source.splitlines()[0] == sync.HEADER
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        infos = archive.infolist()
        assert [info.filename for info in infos] == sorted(PROJECT_FILES)
        assert {name: archive.read(name).decode("utf-8") for name in archive.namelist()} == PROJECT_FILES
    for info in infos:
        assert info.date_time == (1980, 1, 1, 0, 0, 0)
        assert info.external_attr >> 16 == 0o100644
        assert info.compress_type == zipfile.ZIP_DEFLATED


def test_the_zip_is_byte_identical_across_runs_and_line_endings(root: Path) -> None:
    """Two syncs, and CRLF checkouts, give the same bytes."""
    sync.main([], root)
    first = [(root / name).read_bytes() for name in sync.NOTEBOOKS]
    for name in sync.NOTEBOOKS:
        (root / name).write_text(json.dumps(notebook(PLACEHOLDER), indent=1), encoding="utf-8")
    model = root / "dbt" / "models" / "bronze" / "br_inventory_stock.sql"
    model.write_bytes(model.read_bytes().replace(b"\n", b"\r\n"))
    sync.main([], root)
    assert [(root / name).read_bytes() for name in sync.NOTEBOOKS] == first
    assert sync.build_zip(sync.payload_files(root)) == sync.build_zip(sync.payload_files(root))
    assert sync.main([], root) == 0
    assert [(root / name).read_bytes() for name in sync.NOTEBOOKS] == first


@pytest.mark.parametrize(
    "stray",
    [
        "dbt/profiles.yml",
        "dbt/README.md",
        "dbt/models/bronze/helper.py",
        "dbt/macros/inventory.yml",
        "dbt/target/manifest.sql",
        "dbt/models/.hidden.sql",
        "dbt/logs/dbt.sql",
        "dbt/catalog.db",
    ],
)
def test_files_outside_the_allowlist_are_refused(root: Path, stray: str, capsys) -> None:
    """A stray file under dbt/ stops the sync instead of being packaged or skipped."""
    path = root / stray
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("x\n", encoding="utf-8")
    before = [(root / name).read_bytes() for name in sync.NOTEBOOKS]
    assert sync.main([], root) == 1
    assert stray in capsys.readouterr().err
    assert [(root / name).read_bytes() for name in sync.NOTEBOOKS] == before
    assert sync.main(["--check"], root) == 1


@pytest.mark.parametrize("module", ["inventory_lineage.py", "run_evidence.py"])
def test_a_missing_lineage_module_is_refused(root: Path, module: str) -> None:
    """Both lineage modules are required parts of the payload."""
    (root / "lineage" / module).unlink()
    with pytest.raises(sync.PayloadError, match=module):
        sync.payload_files(root)


def test_check_flags_a_stale_payload_in_either_notebook(root: Path, capsys) -> None:
    """A source change makes --check fail for both notebooks until resynced."""
    sync.main([], root)
    (root / "dbt" / "macros" / "naming.sql").write_text("{# changed #}\n", encoding="utf-8")
    assert sync.main(["--check"], root) == 1
    assert capsys.readouterr().err.count("stale") == 2
    sync.main([], root)
    assert sync.main(["--check"], root) == 0
    (root / "lineage" / "inventory_lineage.py").write_text("EMITTER = False\n", encoding="utf-8")
    assert sync.main(["--check"], root) == 1
    sync.main([], root)
    (root / "lineage" / "run_evidence.py").write_text("PUBLISHER = False\n", encoding="utf-8")
    assert sync.main(["--check"], root) == 1


def rewrite_cell(root: Path, name, source: str) -> None:
    """Replace the dbt-project cell source of one notebook."""
    path = root / name
    data = json.loads(path.read_text(encoding="utf-8"))
    next(item for item in data["cells"] if item["id"] == sync.CELL_ID)["source"] = source
    path.write_text(json.dumps(data), encoding="utf-8")


def test_check_verifies_the_sha_and_the_archive(root: Path, capsys) -> None:
    """A wrong sha, non-zip bytes or invalid base64 fail --check."""
    sync.main([], root)
    data, digest = payload(root)
    encoded = base64.b64encode(data).decode("ascii")
    wrong_sha = sync.cell_source(data).replace(digest, "0" * 64)
    rewrite_cell(root, sync.NOTEBOOKS[1], wrong_sha)
    assert sync.main(["--check"], root) == 1
    err = capsys.readouterr().err
    assert "SHA-256" in err and sync.NOTEBOOKS[1].name in err and sync.NOTEBOOKS[0].name not in err
    not_a_zip = b"not a zip"
    rewrite_cell(
        root,
        sync.NOTEBOOKS[1],
        f'{sync.HEADER}\n{sync.ZIP_NAME} = "{base64.b64encode(not_a_zip).decode()}"\n'
        f'{sync.SHA_NAME} = "{hashlib.sha256(not_a_zip).hexdigest()}"\n',
    )
    assert sync.main(["--check"], root) == 1
    assert "not a zip" in capsys.readouterr().err
    rewrite_cell(root, sync.NOTEBOOKS[1], sync.cell_source(data).replace(encoded, encoded[:-4] + "!!!!"))
    assert sync.main(["--check"], root) == 1
    assert "base64" in capsys.readouterr().err
    assert sync.main([], root) == 0
    assert sync.main(["--check"], root) == 0


@pytest.mark.parametrize(
    "edit",
    [
        lambda source: source.replace(sync.HEADER + "\n", ""),
        lambda source: source + "\nimport os",
        lambda source: source.replace(f'{sync.SHA_NAME} = "', f'{sync.SHA_NAME} = str("') + ")",
        lambda source: source.replace(sync.SHA_NAME, "OTHER_NAME"),
        lambda source: source + f'\n{sync.SHA_NAME} = ""',
        lambda source: source + "\n" + next(line for line in source.splitlines() if line.startswith(sync.SHA_NAME)),
    ],
)
def test_check_refuses_hand_edited_cells(root: Path, edit) -> None:
    """Anything but the generated two-assignment cell fails --check."""
    sync.main([], root)
    data, _ = payload(root)
    rewrite_cell(root, sync.NOTEBOOKS[0], edit(sync.cell_source(data)))
    assert sync.main(["--check"], root) == 1
    assert sync.main([], root) == 0
    assert sync.main(["--check"], root) == 0


def test_generated_cell_ends_without_a_newline(root: Path) -> None:
    """A notebook cell's last line has no newline; with one, `ruff format --check` rejects both notebooks."""
    sync.main([], root)
    data, _ = payload(root)
    assert not sync.cell_source(data).endswith("\n")
    assert cell(root)["source"][-1].startswith(f'{sync.SHA_NAME} = "')
    assert not cell(root)["source"][-1].endswith("\n")


def test_a_notebook_without_the_cell_is_an_error(root: Path) -> None:
    """A notebook missing the dbt-project cell is an error, not silently skipped."""
    path = root / sync.NOTEBOOKS[0]
    data = json.loads(path.read_text(encoding="utf-8"))
    data["cells"] = [item for item in data["cells"] if item["id"] != sync.CELL_ID]
    path.write_text(json.dumps(data), encoding="utf-8")
    assert sync.main(["--check"], root) == 1
    with pytest.raises(sync.PayloadError, match="exactly one code cell"):
        sync.sync(root, check=False)
