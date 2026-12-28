"""Exercise the MinIO cloud-init command with only shell mocks, never host services."""

import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import textwrap

import pytest

BOOTSTRAP = Path(__file__).resolve().parents[1] / "infra" / "minio-cloud-init.yaml"
STARTUP = BOOTSTRAP.parent / "minio_start.py"
MOCKS = r"""
dpkg_query() {
  printf 'package:%s\n' "$3" >&2
  if [ "$FAIL_STEP" = "package-status" ]; then
    printf 'deinstall ok config-files'
    return 0
  fi
  printf 'install ok installed'
  [ "$FAIL_STEP" != "package" ]
}
test() {
  if [ "$1" = "-x" ]; then
    if [ "$2" = "/usr/local/bin/inventory-minio-start.py" ]; then
      printf 'verify-start\n' >&2
      [ "$FAIL_STEP" != "verify-start" ]
    else
      printf 'verify\n' >&2
      [ "$FAIL_STEP" != "verify" ]
    fi
  elif [ "$1" = "!" ]; then
    [ "$FAIL_STEP" != "existing-binary" ]
  else
    [ "$@" ]
  fi
}
python3() {
  printf 'validate-start\n' >&2
  [ "$1" = "-c" ] && [ "$3" = "/usr/local/bin/inventory-minio-start.py" ] || return 98
  [ "$FAIL_STEP" != "syntax" ] || return 1
  "$TEST_PYTHON" "$1" "$2" "$TEST_STARTUP"
}
useradd() {
  printf 'useradd\n' >&2
  [ "$FAIL_STEP" != "useradd" ]
}
mkdir() {
  printf 'mkdir:%s\n' "$*" >&2
  [ "$FAIL_STEP" != "mkdir" ] || return 1
  [ "$FAIL_STEP" != "cache-mkdir" ] || [ "$3" != /var/cache/inventory-minio-go ] || return 1
  [ "$FAIL_STEP" != "build-cache-mkdir" ] || [ "$3" != /var/cache/inventory-minio-build ]
}
chown() {
  printf 'chown\n' >&2
  [ "$FAIL_STEP" != "chown" ]
}
go() {
  printf 'go\n' >&2
  [ -z "${HOME+x}" ] || return 91
  [ "$GOPATH" = /var/cache/inventory-minio-go ] || return 92
  [ "$GOMODCACHE" = /var/cache/inventory-minio-go/pkg/mod ] || return 93
  [ "$GOCACHE" = /var/cache/inventory-minio-build ] || return 94
  [ "$GOBIN" = /usr/local/bin ] || return 95
  [ "$GOTOOLCHAIN" = auto ] || return 96
  [ "$*" = "install github.com/minio/minio@9e49d5e7a648f00e26f2246f4dc28e6b07f8c84a" ] || return 97
  [ "$FAIL_STEP" != "go" ]
}
systemctl() {
  printf 'systemctl:%s\n' "$*" >&2
  [ "$FAIL_STEP" != "$1" ]
}
unset HOME GOPATH GOMODCACHE GOCACHE
"""


def _command() -> tuple[str, str]:
    """Extract the single shell command without adding a test dependency on YAML."""
    content = BOOTSTRAP.read_text(encoding="utf-8")
    match = re.fullmatch(
        r"(?s).*?\nruncmd:\s*\n  - - sh\n    - (-\w+)\n    - \|\n((?:      .*(?:\n|$))+)",
        content,
    )
    assert match, "runcmd must be one ordered shell command"
    return match.group(1), textwrap.dedent(match.group(2))


def _shell() -> str:
    shell = shutil.which("sh")
    if shell:
        return shell
    git = shutil.which("git")
    assert git, "A POSIX shell or Git for Windows is required"
    return str(Path(git).resolve().parent.parent / "usr" / "bin" / "sh.exe")


def _run(  # pylint: disable=too-many-arguments
    fail_step: str = "",
    *,
    flags: str | None = None,
    script: str | None = None,
    wrapped: bool = False,
    append_enable: bool = False,
    startup: Path = STARTUP,
) -> subprocess.CompletedProcess[str]:
    original_flags, original_script = _command()
    env = os.environ.copy()
    for key in ("HOME", "GOPATH", "GOMODCACHE", "GOCACHE"):
        env.pop(key, None)
    env.update(PATH="", FAIL_STEP=fail_step, TEST_PYTHON=sys.executable, TEST_STARTUP=str(startup))
    shell = _shell()
    # Ubuntu's /bin/sh rejects hyphens in function names. Map just the mocked command.
    body = (script if script is not None else original_script).replace("$(dpkg-query ", "$(dpkg_query ")
    command = [shell, flags or original_flags, MOCKS + body]
    if wrapped:
        # Cloud-init's generated runcmd script runs entries without setting errexit.
        wrapper = MOCKS + '\n"$1" "$2" "$3"\n'
        if append_enable:
            wrapper += "systemctl daemon-reload\nsystemctl enable inventory-minio.service\n"
        command = [shell, "-c", wrapper, "cloud-init", *command]
    return subprocess.run(
        command,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


def _assert_stops_before_enable(result: subprocess.CompletedProcess[str]) -> None:
    assert result.returncode != 0, result.stderr
    assert "systemctl:enable" not in result.stderr


def test_success_without_home_creates_caches_before_install_and_enables_last() -> None:
    """The executable is verified before reload and enable, with explicit writable caches."""
    result = _run()
    assert result.returncode == 0, result.stderr
    events = result.stderr.splitlines()
    assert events.index("verify-start") < events.index("validate-start") < events.index("useradd")
    assert events.index("useradd") < events.index("chown") < events.index("go")
    assert events.index("go") < events.index("verify")
    cache_dirs = [
        "mkdir:-m 0700 /var/cache/inventory-minio-go",
        "mkdir:-m 0700 /var/cache/inventory-minio-build",
        "mkdir:-m 0700 /var/cache/inventory-minio-go/pkg /var/cache/inventory-minio-go/pkg/mod",
    ]
    assert all(events.index(event) < events.index("go") for event in cache_dirs)
    assert events[-2:] == ["systemctl:daemon-reload", "systemctl:enable inventory-minio.service"]


@pytest.mark.parametrize(
    "fail_step",
    [
        "package",
        "package-status",
        "existing-binary",
        "verify-start",
        "syntax",
        "useradd",
        "mkdir",
        "chown",
        "cache-mkdir",
        "build-cache-mkdir",
        "go",
        "verify",
        "daemon-reload",
    ],
)
def test_prerequisite_failure_is_reported_without_enabling(fail_step: str) -> None:
    """No failing bootstrap step may be masked by a later successful command."""
    _assert_stops_before_enable(_run(fail_step))


def test_enable_failure_is_reported() -> None:
    """A systemd enable error also fails cloud-init."""
    assert _run("enable").returncode != 0


@pytest.mark.parametrize("source", ["def broken(:\n    pass\n", "return 1\n"])
def test_invalid_startup_syntax_stops_before_enable(tmp_path: Path, source: str) -> None:
    """An executable-looking but invalid injected startup script must fail bootstrap."""
    startup = tmp_path / "invalid.py"
    startup.write_text(source, encoding="utf-8")
    result = _run(startup=startup)
    assert "validate-start" in result.stderr.splitlines()
    _assert_stops_before_enable(result)


def test_cloud_init_wrapper_reports_success() -> None:
    """The wrapper really runs the child bootstrap and its final command."""
    result = _run(wrapped=True)
    assert result.returncode == 0, result.stderr
    assert "systemctl:enable inventory-minio.service" in result.stderr


@pytest.mark.parametrize(
    ("fail_step", "event"),
    [
        ("useradd", "useradd"),
        ("cache-mkdir", "mkdir:-m 0700 /var/cache/inventory-minio-go"),
        ("build-cache-mkdir", "mkdir:-m 0700 /var/cache/inventory-minio-build"),
        ("go", "go"),
        ("verify", "verify"),
    ],
)
def test_cloud_init_wrapper_reports_early_failure(fail_step: str, event: str) -> None:
    """The generated shell script's final status reflects the sole runcmd entry."""
    result = _run(fail_step, wrapped=True)
    assert event in result.stderr.splitlines()
    _assert_stops_before_enable(result)


def test_mutations_are_detected() -> None:
    """Prove tests catch both missing module cache and a removed fail-fast flag."""
    _, script = _command()
    missing_cache = script.replace("GOMODCACHE=/var/cache/inventory-minio-go/pkg/mod ", "")
    assert missing_cache != script
    assert _run(script=missing_cache).returncode != 0
    with pytest.raises(AssertionError):
        _assert_stops_before_enable(_run("go", flags="-c"))
    masked = _run("go", wrapped=True, append_enable=True)
    assert "go" in masked.stderr.splitlines()
    with pytest.raises(AssertionError):
        _assert_stops_before_enable(masked)
