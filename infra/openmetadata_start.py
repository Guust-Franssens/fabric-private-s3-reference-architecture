"""Start the private OpenMetadata stack on its VM.

Runs as root from inventory-openmetadata.service. It generates the stack's secrets on first boot, writes them only to
root-owned files under /etc/inventory-openmetadata, starts the digest-pinned Compose project, waits for the server and
replaces the vendor's default administrator password. Nothing secret is printed or passed on a command line.
"""

from __future__ import annotations

import base64
import http.client
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import time
from typing import Callable

CONFIG_DIR = Path("/etc/inventory-openmetadata")
COMPOSE_FILE = CONFIG_DIR / "compose.yaml"
ENV_FILE = CONFIG_DIR / "stack.env"
ADMIN_PASSWORD_FILE = CONFIG_DIR / "admin-password"
CA_DIR = CONFIG_DIR / "ca"
PROJECT = "inventory-openmetadata"
SERVER = ("127.0.0.1", 8585)
ADMIN_EMAIL = "admin@open-metadata.org"
# The vendor's documented first-login credentials; replaced as soon as the server answers.
DEFAULT_ADMIN_PASSWORD = "admin"


class StartupError(RuntimeError):
    """A fixed, secret-free diagnostic."""


def _write_secret(path: Path, content: str) -> None:
    """Create a root-only file; an existing file is never overwritten."""
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as stream:
        stream.write(content)


def ensure_env(config_dir: Path = CONFIG_DIR) -> bool:
    """Generate the MySQL root password and Fernet key once. Returns True when files were created."""
    env_file = config_dir / "stack.env"
    if env_file.is_symlink():
        raise StartupError("The stack environment file must not be a symbolic link.")
    if env_file.exists():
        return False
    fernet = base64.urlsafe_b64encode(secrets.token_bytes(32)).decode("ascii")
    _write_secret(env_file, f"MYSQL_ROOT_PASSWORD={secrets.token_urlsafe(32)}\nFERNET_KEY={fernet}\n")
    return True


def _run(command: list[str], stage: str, *, timeout: int = 1800) -> str:
    try:
        result = subprocess.run(command, capture_output=True, text=True, timeout=timeout, check=False)
    except (OSError, subprocess.TimeoutExpired):
        raise StartupError(f"{stage} could not run.") from None
    if result.returncode:
        # Tool diagnostics may echo environment values; report only the fixed stage.
        raise StartupError(f"{stage} failed with exit code {result.returncode}.")
    return result.stdout


def compose_command() -> list[str]:
    """The Compose invocation shared by start and stop."""
    return [
        "docker",
        "compose",
        "--project-name",
        PROJECT,
        "--env-file",
        str(ENV_FILE),
        "--file",
        str(COMPOSE_FILE),
    ]


def start_stack(run: Callable[..., str] = _run) -> None:
    """Pull nothing new on a restart: digest-pinned images are already local after the first start."""
    run(["docker", "compose", "version"], "Docker Compose check", timeout=60)
    run([*compose_command(), "up", "--detach", "--wait", "--wait-timeout", "1500"], "OpenMetadata start")


def _request(method: str, path: str, body: dict | None = None, token: str | None = None) -> tuple[int, dict | None]:
    headers = {"Accept": "application/json"}
    payload = None
    if body is not None:
        payload = json.dumps(body)
        headers["Content-Type"] = "application/json"
    if token:
        headers["Authorization"] = f"Bearer {token}"
    connection = http.client.HTTPConnection(*SERVER, timeout=30)
    try:
        connection.request(method, path, body=payload, headers=headers)
        response = connection.getresponse()
        data = response.read()
    except (OSError, http.client.HTTPException):
        raise StartupError(f"OpenMetadata {method} request could not complete.") from None
    finally:
        connection.close()
    try:
        return response.status, json.loads(data) if data else None
    except json.JSONDecodeError:
        return response.status, None


def _login(password: str) -> str | None:
    encoded = base64.b64encode(password.encode("utf-8")).decode("ascii")
    status, data = _request("POST", "/api/v1/users/login", {"email": ADMIN_EMAIL, "password": encoded})
    if status == 200 and isinstance(data, dict) and isinstance(data.get("accessToken"), str):
        return data["accessToken"]
    return None


def wait_for_server(timeout: int = 900, sleep: Callable[[float], None] = time.sleep) -> None:
    """Poll the version endpoint until the API answers."""
    deadline = time.monotonic() + timeout
    while True:
        try:
            if _request("GET", "/api/v1/system/version")[0] == 200:
                return
        except StartupError:
            pass
        if time.monotonic() > deadline:
            raise StartupError("OpenMetadata did not become ready.")
        sleep(10)


def rotate_admin_password(config_dir: Path = CONFIG_DIR) -> bool:
    """Replace the default administrator password once and record the new one in a root-only file."""
    password_file = config_dir / "admin-password"
    if password_file.exists():
        if _login(password_file.read_text(encoding="utf-8").strip()) is None:
            raise StartupError("The recorded administrator password no longer works.")
        return False
    token = _login(DEFAULT_ADMIN_PASSWORD)
    if token is None:
        raise StartupError("The default administrator password is not valid and none is recorded.")
    new_password = "Om-" + secrets.token_urlsafe(24) + "-1a"
    body = {
        "username": "admin",
        "oldPassword": DEFAULT_ADMIN_PASSWORD,
        "newPassword": new_password,
        "confirmPassword": new_password,
        "requestType": "SELF",
    }
    # Record the new password first: if the change succeeds but the process dies, the file is still the truth.
    _write_secret(password_file, new_password + "\n")
    status, _ = _request("PUT", "/api/v1/users/changePassword", body, token)
    if status not in (200, 204) or _login(new_password) is None:
        password_file.unlink()
        raise StartupError(f"The administrator password change returned HTTP {status}.")
    return True


def main() -> int:
    """Generate secrets, start the stack and secure the administrator account."""
    stage = "configuration"
    try:
        CA_DIR.mkdir(mode=0o755, parents=True, exist_ok=True)
        if not COMPOSE_FILE.is_file():
            raise StartupError("The Compose file is missing.")
        stage = "secret generation"
        ensure_env()
        stage = "containers"
        start_stack()
        stage = "server readiness"
        wait_for_server()
        stage = "administrator password"
        rotate_admin_password()
        return 0
    except StartupError as error:
        print(f"OpenMetadata startup failed: {error}", file=sys.stderr)
    except Exception:  # pylint: disable=broad-exception-caught
        # Unexpected exceptions may carry secret-bearing context; never print them.
        print(f"OpenMetadata startup failed during {stage}.", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
