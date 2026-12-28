"""Verify local binding leaves the public template and secrets untouched."""

import ast
import copy
import ctypes
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import tempfile
from uuid import uuid4
import xml.etree.ElementTree as ET

import pytest

from scripts import bind_notebook
from tests.support import public_certificate


def _values(*, ca: bool = True) -> dict[str, str]:
    return {
        "workspace_id": str(uuid4()),
        "lakehouse_id": str(uuid4()),
        "environment_id": str(uuid4()),
        "lakehouse_name": "inventory_lh_operations",
        "bucket": "another-demo-bucket",
        "vault_url": "https://demo-vault.vault.azure.net/",
        "s3_endpoint": "https://s3.example.com:9000",
        "s3_region": "eu-west-1",
        "polaris_uri": "https://polaris.example.com:8181/api/catalog",
        "polaris_catalog": "inventory",
        "polaris_secret_name": "another-polaris-secret",
        "ca_pem": public_certificate(ca=ca),
    }


def test_bind_only_sets_expected_local_metadata_and_references() -> None:
    """The source stays unbound; the copy holds references, not S3 access keys."""
    notebook = json.loads(bind_notebook.TEMPLATE.read_text(encoding="utf-8"))
    before = copy.deepcopy(notebook)
    values = _values()
    bound = bind_notebook.bind(notebook, values)
    assert notebook == before and "dependencies" not in notebook["metadata"]
    for bound_cell in bound["cells"]:
        assert all(line.endswith("\n") for line in bound_cell["source"])
        if bound_cell["cell_type"] == "code":
            ast.parse("".join(bound_cell["source"]), filename=bound_cell["id"])
    dependencies = bound["metadata"]["dependencies"]
    assert dependencies["lakehouse"]["default_lakehouse"] == values["lakehouse_id"]
    assert dependencies["lakehouse"]["default_lakehouse_workspace_id"] == values["workspace_id"]
    assert dependencies["lakehouse"]["default_lakehouse_name"] == values["lakehouse_name"]
    assert dependencies["environment"]["environmentId"] == values["environment_id"]
    assert dependencies["environment"]["workspaceId"] == values["workspace_id"]
    cell = next(cell for cell in bound["cells"] if cell["id"] == "parameters")
    parameters = {
        node.targets[0].id: ast.literal_eval(node.value)
        for node in ast.parse("".join(cell["source"])).body
        if isinstance(node, ast.Assign)
    }
    assert parameters["KEY_VAULT_URL"] == values["vault_url"]
    assert parameters["S3_BUCKET"] == values["bucket"]
    assert parameters["S3_ENDPOINT"] == values["s3_endpoint"]
    assert parameters["S3_REGION"] == values["s3_region"]
    assert "S3_SECRET_NAME" not in parameters
    assert parameters["POLARIS_URI"] == values["polaris_uri"]
    assert parameters["POLARIS_CATALOG"] == values["polaris_catalog"]
    assert parameters["POLARIS_SECRET_NAME"] == values["polaris_secret_name"]
    assert parameters["PUBLIC_CA_PEM"] == values["ca_pem"]
    assert parameters["EXECUTION_ID"] == ""
    assert "secret_key" not in "".join(cell["source"])


INVALID_BINDINGS = {
    "invalid_id": ("workspace_id", "not-a-uuid"),
    "bad_ca": ("ca_pem", "not a certificate"),
    "bad_vault": ("vault_url", "https://demo.invalid/?secret=example"),
    "bad_bucket": ("bucket", "a/b"),
    "bad_polaris_uri": ("polaris_uri", "https://Polaris.example.com:8181/api/catalog?token=hidden"),
    "missing_polaris_port": ("polaris_uri", "https://polaris.example.com/api/catalog"),
    "wrong_polaris_port": ("polaris_uri", "https://polaris.example.com:9000/api/catalog"),
    "bad_polaris_catalog": ("polaris_catalog", "invalid/catalog"),
    "bad_polaris_secret_name": ("polaris_secret_name", "secret value"),
    "missing_s3_port": ("s3_endpoint", "https://s3.example.com"),
    "s3_endpoint_path": ("s3_endpoint", "https://s3.example.com:9000/bucket"),
    "http_s3_endpoint": ("s3_endpoint", "http://s3.example.com:9000"),
    "bad_s3_region": ("s3_region", "US East 1"),
}


@pytest.mark.parametrize("problem", [*INVALID_BINDINGS, "same_id", "leaf_cert", "private_key"])
def test_invalid_or_sensitive_binding_is_rejected(problem: str) -> None:
    """No malformed IDs, non-CA material, credentials or ambiguous storage target are accepted."""
    notebook = json.loads(bind_notebook.TEMPLATE.read_text(encoding="utf-8"))
    values = _values(ca=problem != "leaf_cert")
    if problem in INVALID_BINDINGS:
        key, value = INVALID_BINDINGS[problem]
        values[key] = value
    elif problem == "same_id":
        values["lakehouse_id"] = values["workspace_id"]
    elif problem == "private_key":
        values["ca_pem"] += "-----BEGIN PRIVATE KEY-----\nAQID\n-----END PRIVATE KEY-----\n"
    with pytest.raises(ValueError):
        bind_notebook.bind(notebook, values)


def test_rejects_duplicate_parameter() -> None:
    """Ambiguous template edits cannot select a hidden second target."""
    notebook = json.loads(bind_notebook.TEMPLATE.read_text(encoding="utf-8"))
    cell = next(cell for cell in notebook["cells"] if cell["id"] == "parameters")
    cell["source"][-1] = cell["source"][-1].rstrip("\n") + "\n"
    cell["source"].append('KEY_VAULT_URL = ""\n')
    with pytest.raises(ValueError, match="unique"):
        bind_notebook.bind(notebook, _values())


def test_parameter_comment_with_unicode_line_separator_stays_valid() -> None:
    """A Unicode separator inside a comment is not a Python physical newline."""
    notebook = json.loads(bind_notebook.TEMPLATE.read_text(encoding="utf-8"))
    cell = next(cell for cell in notebook["cells"] if cell["id"] == "parameters")
    cell["source"].insert(0, "# first\u2028second\n")
    values = _values()
    bound = bind_notebook.bind(notebook, values)
    source = "".join(next(cell for cell in bound["cells"] if cell["id"] == "parameters")["source"])
    try:
        tree = ast.parse(source)
    except SyntaxError:
        tree = None
    assert tree is not None, "Binding produced invalid Python"
    parameters = {node.targets[0].id: ast.literal_eval(node.value) for node in tree.body}
    assert "# first\u2028second\n" in source
    assert parameters["S3_BUCKET"] == values["bucket"]


@pytest.mark.parametrize("ending", ["\r", "\r\n"])
def test_bind_normalizes_physical_line_endings(ending: str) -> None:
    """Valid CR and CRLF notebook source remains valid and is normalized."""
    notebook = json.loads(bind_notebook.TEMPLATE.read_text(encoding="utf-8"))
    for cell in notebook["cells"]:
        cell["source"] = [line.replace("\n", ending) for line in cell["source"]]
    values = _values()
    try:
        bound = bind_notebook.bind(notebook, values)
    except (ValueError, IndexError) as error:
        pytest.fail(f"Valid {ending!r} notebook source was rejected: {error}")
    for cell in bound["cells"]:
        assert all("\r" not in line for line in cell["source"])
        if cell["cell_type"] == "code":
            ast.parse("".join(cell["source"]))
    source = "".join(next(cell for cell in bound["cells"] if cell["id"] == "parameters")["source"])
    parameters = {node.targets[0].id: ast.literal_eval(node.value) for node in ast.parse(source).body}
    assert parameters["S3_BUCKET"] == values["bucket"]


def test_bind_preserves_crlf_across_source_entries() -> None:
    """A CRLF split between source entries is still one physical newline."""
    notebook = json.loads(bind_notebook.TEMPLATE.read_text(encoding="utf-8"))
    cell = next(cell for cell in notebook["cells"] if cell["id"] == "imports")
    cell["source"][-1] = cell["source"][-1].rstrip("\n") + "\n"
    cell["source"].extend(['text = """first\r', '\nsecond"""\n'])
    bound = bind_notebook.bind(notebook, _values())
    source = "".join(next(cell for cell in bound["cells"] if cell["id"] == "imports")["source"])
    tree = ast.parse(source)
    assert ast.literal_eval(tree.body[-1].value) == "first\nsecond"


@pytest.mark.parametrize(
    "name",
    [
        "S3_BUCKET",
        "KEY_VAULT_URL",
        "S3_ENDPOINT",
        "S3_REGION",
        "POLARIS_URI",
        "POLARIS_CATALOG",
        "POLARIS_SECRET_NAME",
        "PUBLIC_CA_PEM",
    ],
)
def test_rejects_bound_parameter_assignment_in_other_cell(name: str) -> None:
    """A later ordinary assignment must not silently override the chosen bucket."""
    notebook = json.loads(bind_notebook.TEMPLATE.read_text(encoding="utf-8"))
    cell = next(cell for cell in notebook["cells"] if cell["id"] == "imports")
    cell["source"][-1] = cell["source"][-1].rstrip("\n") + "\n"
    cell["source"].append(f'{name} = "different-demo-bucket"\n')
    with pytest.raises(ValueError, match=name):
        bind_notebook.bind(notebook, _values())


@pytest.mark.parametrize("ending", ["\n", "\r", "\r\n"])
@pytest.mark.parametrize("representation", ["string", "split"])
def test_bind_accepts_valid_source_representations(ending: str, representation: str) -> None:
    """Notebook source strings and arbitrary list fragments preserve Python text."""
    notebook = json.loads(bind_notebook.TEMPLATE.read_text(encoding="utf-8"))
    cell = next(cell for cell in notebook["cells"] if cell["id"] == "parameters")
    source = "".join(cell["source"]).replace("\n", ending)
    cell["source"] = source if representation == "string" else [source[:7], source[7:]]
    values = _values()
    try:
        bound = bind_notebook.bind(notebook, values)
    except ValueError as error:
        pytest.fail(f"Valid notebook source was rejected: {error}")
    result = "".join(next(item for item in bound["cells"] if item["id"] == "parameters")["source"])
    parameters = {node.targets[0].id: ast.literal_eval(node.value) for node in ast.parse(result).body}
    assert parameters["S3_BUCKET"] == values["bucket"]
    assert "\r" not in result


def test_bind_accepts_non_parameter_string_source() -> None:
    """A non-parameter code cell may also use a string source."""
    notebook = json.loads(bind_notebook.TEMPLATE.read_text(encoding="utf-8"))
    cell = next(cell for cell in notebook["cells"] if cell["id"] == "imports")
    cell["source"] = 'print("hello")\r\nvalue = 1'
    try:
        bound = bind_notebook.bind(notebook, _values())
    except ValueError as error:
        pytest.fail(f"Valid non-parameter string source was rejected: {error}")
    result = next(item for item in bound["cells"] if item["id"] == "imports")
    assert result["source"] == ['print("hello")\n', "value = 1\n"]


@pytest.mark.parametrize(
    "statement",
    [
        'S3_BUCKET: str = "other-bucket"',
        'if True:\n    S3_BUCKET = "other-bucket"',
        'S3_BUCKET, other = ("other-bucket", "")',
        'S3_BUCKET += "-extra"',
        '(S3_BUCKET := "other-bucket")',
        'globals()["S3_BUCKET"] = "other-bucket"',
        "del S3_BUCKET",
        "exec('S3_BUCKET = \"other-bucket\"')",
    ],
)
def test_rejects_parameter_cell_rebinding_forms(statement: str) -> None:
    """Only literal assignments may appear in the parameter cell."""
    notebook = json.loads(bind_notebook.TEMPLATE.read_text(encoding="utf-8"))
    cell = next(cell for cell in notebook["cells"] if cell["id"] == "parameters")
    cell["source"][-1] = cell["source"][-1].rstrip("\n") + "\n"
    cell["source"].extend(f"{line}\n" for line in statement.splitlines())
    with pytest.raises(ValueError):
        bind_notebook.bind(notebook, _values())


@pytest.fixture(name="local_repository")
def _local_repository(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Path, dict[str, str], list[str]]:
    """Set up an isolated Git repository and public certificate for CLI tests."""
    for name in list(os.environ):
        if name.upper().startswith("GIT_"):
            monkeypatch.delenv(name)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(tmp_path / "no-global-config"))
    root = tmp_path / "repository"
    subprocess.run(["git", "init", "-q", str(root)], check=True)
    (root / ".gitignore").write_text(".cache/\n", encoding="utf-8")
    monkeypatch.setattr(bind_notebook, "ROOT", root.resolve())
    values = _values()
    ca_file = root / "ca.pem"
    ca_file.write_text(values["ca_pem"], encoding="ascii")
    args = [
        "--workspace-id",
        values["workspace_id"],
        "--lakehouse-id",
        values["lakehouse_id"],
        "--lakehouse-name",
        values["lakehouse_name"],
        "--environment-id",
        values["environment_id"],
        "--vault-url",
        values["vault_url"],
        "--ca-bundle",
        str(ca_file),
        "--bucket",
        values["bucket"],
        "--s3-endpoint",
        values["s3_endpoint"],
        "--s3-region",
        values["s3_region"],
        "--polaris-uri",
        values["polaris_uri"],
        "--polaris-catalog",
        values["polaris_catalog"],
        "--polaris-secret-name",
        values["polaris_secret_name"],
    ]
    return root, values, args


@pytest.fixture(name="inherited_git_index")
def _inherited_git_index(
    tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch
) -> tuple[Path, Path, dict[str, bytes]]:
    """Provide a synthetic, populated index outside the repository under test."""
    location = tmp_path_factory.mktemp("i")
    env = {name: value for name, value in os.environ.items() if not name.upper().startswith("GIT_")}
    env["GIT_CONFIG_NOSYSTEM"] = "1"
    env["GIT_CONFIG_GLOBAL"] = str(location / "no-global-config")
    outside = location / "o"
    subprocess.run(["git", "init", "-q", str(outside)], env=env, check=True)
    (outside / "marker").write_text("synthetic", encoding="utf-8")
    index = location / "outside.index"
    env["GIT_INDEX_FILE"] = str(index)
    subprocess.run(["git", "-C", str(outside), "add", "--", "marker"], env=env, check=True)
    original = _git_storage_snapshot(outside, index)
    monkeypatch.setenv("GIT_DIR", str(outside / ".git"))
    monkeypatch.setenv("GIT_WORK_TREE", str(outside))
    monkeypatch.setenv("GIT_INDEX_FILE", str(index))
    monkeypatch.setenv("GIT_CONFIG_COUNT", "1")
    monkeypatch.setenv("GIT_CONFIG_KEY_0", "core.ignorecase")
    monkeypatch.setenv("GIT_CONFIG_VALUE_0", "true")
    return outside, index, original


def _git_storage_snapshot(repository: Path, index: Path) -> dict[str, bytes]:
    """Capture repository metadata, working tree and the separate index."""
    git_dir = repository / ".git"
    snapshot = {"<external-index>": index.read_bytes()}
    for root, label in ((git_dir, "<git>"), (repository, "<worktree>")):
        for path in root.rglob("*"):
            relative = path.relative_to(root)
            if root == repository and relative.parts[0] == ".git":
                continue
            if path.is_symlink() or (
                os.name == "nt" and path.lstat().st_file_attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT
            ):
                value = b"L" + os.fsencode(os.readlink(path))
            elif path.is_dir():
                value = b"D"
            else:
                value = b"F" + path.read_bytes()
            snapshot[f"{label}/{relative.as_posix()}"] = value
    return snapshot


@pytest.mark.skipif(os.name != "nt", reason="Windows junctions only")
def test_git_storage_snapshot_detects_retargeted_junction(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A junction's target matters even when both directories have identical contents."""
    monkeypatch.setenv("JUNCTION_PROBE", "not-the-path")
    root = tmp_path / "junction&%JUNCTION_PROBE%!JUNCTION_PROBE!"
    root.mkdir()
    repository = root / "repository"
    (repository / ".git").mkdir(parents=True)
    index = root / "index"
    index.write_bytes(b"index")
    first, second = root / "first", root / "second"
    for target in (first, second):
        target.mkdir()
        (target / "marker").write_text("identical", encoding="utf-8")
    junction = repository / "junction"

    def create_junction(target: Path) -> None:
        env = os.environ | {"JUNCTION_TEST_LINK": str(junction), "JUNCTION_TEST_TARGET": str(target)}
        subprocess.run(
            'cmd.exe /d /v:off /c mklink /J "%JUNCTION_TEST_LINK%" "%JUNCTION_TEST_TARGET%"',
            env=env,
            check=True,
            capture_output=True,
        )

    try:
        create_junction(first)
        original = _git_storage_snapshot(repository, index)
        junction.rmdir()
        create_junction(second)
        assert _git_storage_snapshot(repository, index) != original
    finally:
        if junction.exists():
            junction.rmdir()


def _nested_isolation_passed(report: bytes) -> bool:
    """Require one genuinely passed isolation case, regardless of textual output."""
    try:
        cases = ET.fromstring(report).iter("testcase")
        cases = list(cases)
    except ET.ParseError:
        return False
    return (
        len(cases) == 1
        and cases[0].get("name") == "test_local_repository_isolates_inherited_git_environment"
        and not any(cases[0].find(status) is not None for status in ("skipped", "failure", "error"))
    )


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        ("", True),
        ('<skipped message="::test_local_repository_isolates_inherited_git_environment PASSED"/>', False),
        ("<failure/>", False),
        ("<error/>", False),
    ],
)
def test_nested_isolation_report_requires_a_pass(body: str, expected: bool) -> None:
    """Skip and failure text cannot impersonate a passed test."""
    report = (
        '<testsuite><testcase name="test_local_repository_isolates_inherited_git_environment">'
        f"{body}</testcase></testsuite>"
    ).encode()
    assert _nested_isolation_passed(report) is expected
    assert not _nested_isolation_passed(b"invalid")
    assert not _nested_isolation_passed(b"<testsuite/>")
    assert not _nested_isolation_passed(b'<testsuite><testcase name="other"/></testsuite>')
    assert not _nested_isolation_passed(
        b'<testsuite><testcase name="test_local_repository_isolates_inherited_git_environment"/>'
        b'<testcase name="other"/></testsuite>'
    )


def test_local_repository_isolates_inherited_git_environment(
    inherited_git_index: tuple[Path, Path, dict[str, bytes]],
    local_repository: tuple[Path, dict[str, str], list[str]],
    capsys: pytest.CaptureFixture,
) -> None:
    """Inherited Git settings neither redirect staging nor mask tracked-cache detection."""
    outside, index, original = inherited_git_index
    root, _, args = local_repository
    assert not outside.is_relative_to(root) and not index.is_relative_to(root)
    assert "GIT_DIR" not in os.environ and "GIT_WORK_TREE" not in os.environ
    tracked = root / ".cache" / "tracked.ipynb"
    tracked.parent.mkdir()
    tracked.write_text("placeholder", encoding="utf-8")
    subprocess.run(["git", "-C", str(root), "add", "-f", "--", str(tracked)], check=True)
    tracked.unlink()
    names = subprocess.run(
        ["git", "-C", str(root), "ls-files", "--cached"], check=True, capture_output=True, text=True
    ).stdout.splitlines()
    assert ".cache/tracked.ipynb" in names
    assert _git_storage_snapshot(outside, index) == original
    assert not any(
        name.upper().startswith("GIT_")
        for name in os.environ
        if name not in {"GIT_CONFIG_NOSYSTEM", "GIT_CONFIG_GLOBAL"}
    )
    output = Path(f"{tracked}.") if os.name == "nt" else root / ".cache" / "different.ipynb"
    assert bind_notebook.main([*args, "--output", str(output)]) == 1
    assert "The .cache directory must contain no tracked Git paths." in capsys.readouterr().err
    assert not output.exists()
    assert _git_storage_snapshot(outside, index) == original


@pytest.mark.parametrize("overrides", ["index", "repository", "combined"])
def test_fixture_setup_ignores_caller_git_overrides(tmp_path: Path, overrides: str) -> None:
    """The setup itself must not write into the caller's repository or object store."""
    env = {name: value for name, value in os.environ.items() if not name.upper().startswith("GIT_")}
    env["GIT_CONFIG_NOSYSTEM"] = "1"
    env["GIT_CONFIG_GLOBAL"] = str(tmp_path / "no-global-config")
    outside = tmp_path / "caller-repository"
    index = tmp_path / "caller.index"
    subprocess.run(["git", "init", "-q", str(outside)], env=env, check=True)
    marker = outside / "marker"
    marker.write_text("before", encoding="utf-8")
    subprocess.run(
        ["git", "-C", str(outside), "add", "--", "marker"], env={**env, "GIT_INDEX_FILE": str(index)}, check=True
    )
    marker.write_text("after", encoding="utf-8")
    original = _git_storage_snapshot(outside, index)
    env.update({"GIT_CONFIG_COUNT": "1", "GIT_CONFIG_KEY_0": "core.ignorecase", "GIT_CONFIG_VALUE_0": "true"})
    if overrides in {"index", "combined"}:
        env["GIT_INDEX_FILE"] = str(index)
    if overrides in {"repository", "combined"}:
        env["GIT_DIR"] = str(outside / ".git")
        env["GIT_WORK_TREE"] = str(outside)
        env["GIT_OBJECT_DIRECTORY"] = str(outside / ".git" / "objects")
    env.pop("PYTEST_ADDOPTS", None)
    project = Path(__file__).resolve().parents[1]
    with tempfile.TemporaryDirectory(prefix="g") as disposable_parent:
        report_path = Path(disposable_parent) / "result.xml"
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "pytest",
                f"{Path(__file__).resolve()}::test_local_repository_isolates_inherited_git_environment",
                "--basetemp",
                str(Path(disposable_parent) / "b"),
                "-o",
                "addopts=",
                "-o",
                "xfail_strict=true",
                f"--junitxml={report_path}",
            ],
            cwd=project,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        report = report_path.read_bytes() if report_path.exists() else b""
    diagnostics = f"Nested pytest exit {result.returncode}:\n{result.stdout}\n{result.stderr}"
    try:
        after = _git_storage_snapshot(outside, index)
    except OSError as error:
        pytest.fail(f"Cannot snapshot caller repository or index: {error}\n{diagnostics}", pytrace=False)
    assert after == original, f"Caller repository or index was modified.\n{diagnostics}"
    assert result.returncode == 0, diagnostics
    assert _nested_isolation_passed(report), f"Nested isolation test did not pass.\n{diagnostics}"


def test_cli_writes_ignored_file_once(local_repository: tuple[Path, dict[str, str], list[str]]) -> None:
    """A second binding cannot overwrite the first, even with different values."""
    root, values, args = local_repository
    output = root / ".cache" / "bound.ipynb"
    assert bind_notebook.main([*args, "--output", str(output)]) == 0
    original = output.read_bytes()
    bound = json.loads(original)
    source = "".join(next(cell for cell in bound["cells"] if cell["id"] == "parameters")["source"])
    parameters = {node.targets[0].id: ast.literal_eval(node.value) for node in ast.parse(source).body}
    assert parameters["S3_BUCKET"] == values["bucket"]
    assert parameters["S3_ENDPOINT"] == values["s3_endpoint"]
    assert parameters["S3_REGION"] == values["s3_region"]
    assert parameters["POLARIS_URI"] == values["polaris_uri"]
    assert parameters["POLARIS_CATALOG"] == values["polaris_catalog"]
    assert parameters["POLARIS_SECRET_NAME"] == values["polaris_secret_name"]
    assert bound["metadata"]["dependencies"]["environment"]["workspaceId"] == values["workspace_id"]
    assert bind_notebook.main([*args, "--bucket", "different-bucket", "--output", str(output)]) == 1
    assert output.read_bytes() == original
    staged = subprocess.run(
        ["git", "-C", str(root), "add", "--dry-run", "--all"], check=True, capture_output=True, text=True
    )
    assert "bound.ipynb" not in staged.stdout


@pytest.mark.parametrize("output_name", ["bound.ipynb", ".cache/../bound.ipynb", ".cache/nested/bound.ipynb"])
def test_cli_rejects_output_outside_direct_cache(
    local_repository: tuple[Path, dict[str, str], list[str]], output_name: str
) -> None:
    """Unignored paths and path traversal cannot publish bound settings."""
    root, _, args = local_repository
    output = root / output_name
    assert bind_notebook.main([*args, "--output", str(output)]) == 1
    assert not output.exists()


def test_cli_rejects_tracked_missing_output(local_repository: tuple[Path, dict[str, str], list[str]]) -> None:
    """An ignored but already tracked path is not a private output."""
    root, _, args = local_repository
    output = root / ".cache" / "tracked.ipynb"
    output.parent.mkdir()
    output.write_text("placeholder", encoding="utf-8")
    subprocess.run(["git", "-C", str(root), "add", "-f", "--", str(output)], check=True)
    output.unlink()
    assert bind_notebook.main([*args, "--output", str(output)]) == 1
    assert not output.exists()


@pytest.mark.skipif(os.name != "nt", reason="Windows filename equivalence regression")
@pytest.mark.parametrize("alias", ["trailing_dot", "stream", "short_name"])
def test_cli_rejects_windows_alias_of_missing_tracked_file(
    local_repository: tuple[Path, dict[str, str], list[str]], monkeypatch: pytest.MonkeyPatch, alias: str
) -> None:
    """An ignored spelling must not recreate a tracked file via a Windows alias."""
    root, _, args = local_repository
    tracked = root / ".cache" / "inventory_notebook_example.ipynb"
    tracked.parent.mkdir()
    tracked.write_text("placeholder", encoding="utf-8")
    if alias == "short_name":
        short = ctypes.create_unicode_buffer(32768)
        length = ctypes.windll.kernel32.GetShortPathNameW(str(tracked), short, len(short))
        if not length or Path(short.value).name.lower() == tracked.name.lower():
            pytest.skip("8.3 short names unavailable on this volume")
        tracked.unlink()
        tracked, output = tracked.parent / Path(short.value).name, tracked
        tracked.write_text("placeholder", encoding="utf-8")
        monkeypatch.setattr(bind_notebook, "OUTPUT", output)
    elif alias == "stream":
        output = Path(f"{tracked}:binding")
    else:
        output = Path(f"{tracked}.")
    subprocess.run(["git", "-C", str(root), "add", "-f", "--", str(tracked)], check=True)
    tracked.unlink()
    command = args if alias == "short_name" else [*args, "--output", str(output)]
    assert bind_notebook.main(command) == 1
    assert not tracked.exists()


def test_cli_rejects_any_tracked_cache_content(local_repository: tuple[Path, dict[str, str], list[str]]) -> None:
    """A tracked cache entry blocks all outputs, including aliases Git cannot identify."""
    root, _, args = local_repository
    tracked = root / ".cache" / "nested" / "tracked.txt"
    tracked.parent.mkdir(parents=True)
    tracked.write_text("placeholder", encoding="utf-8")
    subprocess.run(["git", "-C", str(root), "add", "-f", "--", str(tracked)], check=True)
    tracked.unlink()
    output = root / ".cache" / "different.ipynb"
    assert bind_notebook.main([*args, "--output", str(output)]) == 1
    assert not output.exists()


@pytest.mark.skipif(os.name != "nt", reason="Windows directory alias regression")
def test_cli_rejects_tracked_cache_directory_alias(local_repository: tuple[Path, dict[str, str], list[str]]) -> None:
    """A tracked entry under the cache directory's short name also blocks output."""
    root, _, args = local_repository
    cache = root / ".cache"
    cache.mkdir()
    tracked = cache / "tracked.txt"
    tracked.write_text("placeholder", encoding="utf-8")
    short = ctypes.create_unicode_buffer(32768)
    length = ctypes.windll.kernel32.GetShortPathNameW(str(cache), short, len(short))
    if not length or Path(short.value).name.lower() == cache.name.lower():
        pytest.skip("8.3 directory aliases unavailable on this volume")
    alias = Path(short.value) / tracked.name
    subprocess.run(["git", "-C", str(root), "add", "-f", "--", str(alias)], check=True)
    names = subprocess.run(["git", "-C", str(root), "ls-files"], check=True, capture_output=True, text=True).stdout
    assert names.lower().startswith(Path(short.value).name.lower() + "/")
    tracked.unlink()
    output = cache / "bound.ipynb"
    assert bind_notebook.main([*args, "--output", str(output)]) == 1
    assert not output.exists()


@pytest.mark.skipif(os.name != "nt", reason="Windows directory alias regression")
def test_cli_rejects_tracked_cache_alias_when_cache_is_missing(
    local_repository: tuple[Path, dict[str, str], list[str]],
) -> None:
    """A missing cache must not hide a tracked output under its short directory name."""
    root, _, args = local_repository
    cache = root / ".cache"
    cache.mkdir()
    output = cache / "bound.ipynb"
    output.write_text("placeholder", encoding="utf-8")
    short = ctypes.create_unicode_buffer(32768)
    length = ctypes.windll.kernel32.GetShortPathNameW(str(cache), short, len(short))
    if not length or length >= len(short) or Path(short.value).name.lower() == cache.name.lower():
        pytest.skip("8.3 directory aliases unavailable on this volume")
    alias = Path(short.value) / output.name
    subprocess.run(["git", "-C", str(root), "add", "-f", "--", str(alias)], check=True)
    names = subprocess.run(["git", "-C", str(root), "ls-files"], check=True, capture_output=True, text=True).stdout
    assert names.strip().lower() == f"{alias.parent.name}/{output.name}".lower()
    output.unlink()
    cache.rmdir()
    assert not cache.exists()
    assert bind_notebook.main([*args, "--output", str(output)]) == 1
    assert not output.exists()


@pytest.mark.skipif(os.name != "nt", reason="Windows filename equivalence regression")
def test_cli_rejects_tracked_missing_case_variant(local_repository: tuple[Path, dict[str, str], list[str]]) -> None:
    """A missing tracked path cannot be recreated through a Windows case variant."""
    root, _, args = local_repository
    tracked = root / ".cache" / "Inventory_nb_000_medallion.ipynb"
    output = root / ".cache" / "inventory_nb_000_medallion.ipynb"
    tracked.parent.mkdir()
    tracked.write_text("placeholder", encoding="utf-8")
    if not output.exists():
        pytest.skip("This Windows directory is case-sensitive")
    subprocess.run(["git", "-C", str(root), "add", "-f", "--", str(tracked)], check=True)
    tracked.unlink()
    assert bind_notebook.main([*args, "--output", str(output)]) == 1
    assert not output.exists()


def test_cli_rejects_valid_alternate_git_dir(
    local_repository: tuple[Path, dict[str, str], list[str]],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture,
) -> None:
    """A valid alternate repository must not hide a tracked output."""
    root, _, args = local_repository
    output = root / ".cache" / "tracked.ipynb"
    output.parent.mkdir()
    output.write_text("placeholder", encoding="utf-8")
    subprocess.run(["git", "-C", str(root), "add", "-f", "--", str(output)], check=True)
    output.unlink()
    alternate = root / "alternate"
    subprocess.run(["git", "init", "-q", str(alternate)], check=True)
    monkeypatch.setenv("GIT_DIR", str(alternate / ".git"))
    assert bind_notebook.main([*args, "--output", str(output)]) == 1
    assert "Unset Git index and repository overrides" in capsys.readouterr().err
    assert not output.exists()


def test_cli_rejects_alternate_index_for_tracked_missing_output(
    local_repository: tuple[Path, dict[str, str], list[str]],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture,
) -> None:
    """An alternate index must not hide a tracked output from the ordinary index."""
    root, _, args = local_repository
    output = root / ".cache" / "tracked.ipynb"
    output.parent.mkdir()
    output.write_text("placeholder", encoding="utf-8")
    subprocess.run(["git", "-C", str(root), "add", "-f", "--", str(output)], check=True)
    output.unlink()
    monkeypatch.setenv("GIT_INDEX_FILE", str(root / "alternate-index"))
    assert bind_notebook.main([*args, "--output", str(output)]) == 1
    assert "Unset Git index and repository overrides" in capsys.readouterr().err
    assert not output.exists()


def test_cli_rejects_valid_alternate_worktree_hiding_tracked_output(
    local_repository: tuple[Path, dict[str, str], list[str]],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture,
) -> None:
    """A parent worktree makes Git miss an entry tracked by the real worktree."""
    root, _, args = local_repository
    output = root / ".cache" / "tracked.ipynb"
    output.parent.mkdir()
    output.write_text("placeholder", encoding="utf-8")
    subprocess.run(["git", "-C", str(root), "add", "-f", "--", str(output)], check=True)
    output.unlink()
    monkeypatch.setenv("GIT_WORK_TREE", str(root.parent))
    tracked = subprocess.run(
        ["git", "-C", str(root), "ls-files", "--cached"], check=True, capture_output=True, text=True
    )
    ignored = subprocess.run(["git", "-C", str(root), "check-ignore", "-q", "--", ".cache/tracked.ipynb"], check=False)
    assert tracked.stdout == "" and ignored.returncode == 0
    assert bind_notebook.main([*args, "--output", str(output)]) == 1
    assert "Unset Git index and repository overrides" in capsys.readouterr().err
    assert not output.exists()


@pytest.mark.parametrize("variable", ["GIT_DIR", "GIT_WORK_TREE", "GIT_COMMON_DIR"])
def test_cli_rejects_git_repository_overrides(
    local_repository: tuple[Path, dict[str, str], list[str]],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture,
    variable: str,
) -> None:
    """Git must inspect the intended worktree rather than an environment-selected repository."""
    root, _, args = local_repository
    output = root / ".cache" / "bound.ipynb"
    location = root if variable == "GIT_WORK_TREE" else root / ".git"
    monkeypatch.setenv(variable, str(location))
    assert bind_notebook.main([*args, "--output", str(output)]) == 1
    assert "Unset Git index and repository overrides" in capsys.readouterr().err
    assert not output.exists()


def test_cli_rejects_unignored_cache_output(local_repository: tuple[Path, dict[str, str], list[str]]) -> None:
    """The cache name alone is not proof that the file is ignored."""
    root, _, args = local_repository
    (root / ".gitignore").write_text("", encoding="utf-8")
    output = root / ".cache" / "bound.ipynb"
    assert bind_notebook.main([*args, "--output", str(output)]) == 1
    assert not output.exists()


def test_cli_rejects_cache_symlink(local_repository: tuple[Path, dict[str, str], list[str]]) -> None:
    """A cache alias cannot redirect bound files into an unignored directory."""
    root, _, args = local_repository
    target = root / "unignored"
    target.mkdir()
    try:
        (root / ".cache").symlink_to(target, target_is_directory=True)
    except OSError:
        pytest.skip("Directory symlinks are unavailable")
    assert bind_notebook.main([*args, "--output", str(root / ".cache" / "bound.ipynb")]) == 1
    assert not (target / "bound.ipynb").exists()
