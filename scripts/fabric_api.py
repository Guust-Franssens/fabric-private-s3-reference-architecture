"""
purpose: Call the Fabric REST API through fab with explicit telemetry and bounded LRO polling.
usage:   Imported by scripts.deploy_fabric; not a standalone command.
"""

from __future__ import annotations

from dataclasses import dataclass
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
from typing import Any, Callable
from urllib.parse import urlsplit

from scripts.bind_notebook import ROOT, canonical_id

SKILL_HEADER = "x-ms-fabric-skill=e2e-medallion-architecture"
MAX_GET_RETRIES = 3
GET_RETRY_TIMEOUT = 60


@dataclass(frozen=True)
class Response:
    """A Fabric HTTP response as reported by fab."""

    status: int
    headers: dict[str, str]
    body: Any


class OperationFailed(RuntimeError):
    """A long-running operation reported a definite terminal failure."""


class ReadTransportError(RuntimeError):
    """A read failed before a usable response was returned."""


class RetryLater(TimeoutError, RuntimeError):
    """A throttled read can be retried after the specified interval."""

    def __init__(self, delay: int) -> None:
        super().__init__(f"Fabric returned HTTP 429; retry after {delay} seconds.")
        self.delay = delay


def retry_after(response: Response, *, default: int = 5) -> int:
    """Parse Fabric's documented integer Retry-After seconds."""
    value = response.headers.get("retry-after")
    if value is None:
        return default
    if not isinstance(value, str) or not value.isascii() or not value.isdecimal():
        raise ValueError("Fabric returned an invalid retry-after value.")
    return int(value)


def wait_delay(delay: float, deadline: float) -> None:
    """Wait the entire requested interval, or stop before the deadline."""
    if delay > deadline - time.monotonic():
        raise TimeoutError("Fabric retry delay exceeds the polling timeout.")
    time.sleep(delay)


def operation_status(body: Any) -> str:
    """Reject contradictory operation state without interpreting an error as success."""
    if not isinstance(body, dict):
        raise RuntimeError("Fabric returned an invalid long-running operation status.")
    status = body.get("status")
    if not isinstance(status, str):
        raise RuntimeError("Fabric returned an invalid long-running operation status.")
    if status in {"Failed", "Cancelled"}:
        raise OperationFailed(f"Fabric operation ended in {status}: {body.get('error', '')}")
    if status not in {"Succeeded", "NotStarted", "Running"}:
        raise RuntimeError(f"Fabric returned unknown operation status {status!r}.")
    if body.get("error") is not None:
        raise RuntimeError("Fabric returned an error with a non-failed operation state.")
    return status


def _query_parameters(endpoint: str, params: dict[str, str]) -> str:
    entries = []
    existing_keys = {part.partition("=")[0] for part in endpoint.partition("?")[2].split("&")}
    for key, value in params.items():
        key_ok = isinstance(key, str) and key.isascii() and key.isalnum() and key not in existing_keys
        # fab 1.8 splits --params on commas and strips surrounding whitespace.
        value_ok = isinstance(value, str) and value == value.strip() and not any(char in value for char in (",", "\0"))
        if not key_ok or not value_ok:
            raise ValueError("The continuation token cannot be passed safely through fab's --params parser.")
        entries.append(f"{key}={value}")
    result = ",".join(entries)
    # A trailing space protects a final quote from fab's argument unquoting; its parser then strips the space.
    return f"{result} " if result.endswith(("'", '"')) else result


def _parse_response(stdout: str) -> Response:
    try:
        envelope = json.loads(stdout)
        responses = envelope["result"]["data"]
        if envelope["status"] != "Success" or not isinstance(responses, list) or len(responses) != 1:
            raise ValueError
        response = responses[0]
        status = response["status_code"]
        headers = response["headers"]
        body = response["text"]
        if not isinstance(status, int) or not isinstance(headers, dict):
            raise ValueError
    except (ValueError, KeyError, TypeError):
        raise RuntimeError("Fabric CLI returned an unexpected response envelope.") from None
    normalized_headers = {}
    for key, value in headers.items():
        normalized_key = str(key).lower()
        normalized_value = str(value)
        if (
            normalized_key == "x-ms-operation-id"
            and normalized_key in normalized_headers
            and normalized_headers[normalized_key] != normalized_value
        ):
            raise RuntimeError("Fabric CLI returned conflicting operation ID headers.")
        normalized_headers[normalized_key] = normalized_value
    return Response(status, normalized_headers, None if body == "" else body)


def request(
    method: str,
    endpoint: str,
    payload: dict[str, Any] | None = None,
    *,
    params: dict[str, str] | None = None,
) -> Response:
    """Issue a single Fabric request; callers explicitly decide how to handle each status."""
    if method not in {"get", "post", "delete"} or not endpoint or endpoint.startswith(("/", "http:")):
        raise ValueError("Use a supported Fabric method and a relative API endpoint.")
    if "://" in endpoint or ".." in endpoint.partition("?")[0].split("/"):
        raise ValueError("Fabric requests must stay on the configured Fabric API.")
    command = [
        "fab",
        "api",
        endpoint,
        "--method",
        method,
        "--show_headers",
        "--output_format",
        "json",
        "--headers",
        f"{SKILL_HEADER},content-type=application/json",
    ]
    if params:
        command.extend(["--params", _query_parameters(endpoint, params)])
    temporary_path = None
    try:
        if payload is not None:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                suffix=".json",
                prefix="fabric-request-",
                dir=ROOT / ".cache",
                delete=False,
            ) as stream:
                temporary_path = Path(stream.name)
                json.dump(payload, stream, ensure_ascii=False)
            command.extend(["--input", str(temporary_path)])
        environment = os.environ.copy()
        environment["PYTHONUTF8"] = "1"
        result = subprocess.run(command, check=False, capture_output=True, text=True, encoding="utf-8", env=environment)
    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)
    if result.returncode:
        detail = result.stderr.strip() or result.stdout.strip() or f"exit code {result.returncode}"
        error = ReadTransportError if method == "get" else RuntimeError
        raise error(f"Fabric CLI {method.upper()} {endpoint} failed: {detail}")
    return _parse_response(result.stdout)


def require(response: Response, statuses: set[int], operation: str) -> Any:
    """Fail explicitly when a Fabric API call does not return an expected status."""
    if response.status not in statuses:
        if response.status == 429:
            raise RetryLater(retry_after(response))
        body = response.body if isinstance(response.body, dict) else {}
        detail = body.get("message") or body.get("errorCode") or "no error details"
        raise RuntimeError(f"{operation} failed with HTTP {response.status}: {detail}")
    return response.body


def get_with_retries(
    endpoint: str,
    *,
    params: dict[str, str] | None = None,
    timeout: float = GET_RETRY_TIMEOUT,
    on_delay: Callable[[int], None] | None = None,
    before_retry: Callable[[], None] | None = None,
    validate_response: Callable[[Response], None] | None = None,
) -> Response:
    # pylint: disable=too-many-arguments
    """Retry only safe GETs after 429, honoring Retry-After within bounded limits."""
    deadline = time.monotonic() + timeout
    retries = 0
    while True:
        if retries and before_retry is not None:
            before_retry()
        response = request("get", endpoint, params=params) if params else request("get", endpoint)
        if validate_response is not None:
            validate_response(response)
        if response.status != 429:
            return response
        delay = retry_after(response)
        if on_delay is not None:
            on_delay(delay)
        if retries >= MAX_GET_RETRIES:
            raise RetryLater(delay)
        retries += 1
        try:
            wait_delay(delay, deadline)
        except TimeoutError:
            raise RetryLater(delay) from None


def _continuation_request(endpoint: str, token: str) -> tuple[str, dict[str, str] | None]:
    needs_uri = "," in token or token != token.strip()
    uri_safe = not any(char in token for char in ("\0", "&", "=", "?")) and "://" not in token
    if needs_uri and uri_safe:
        separator = "&" if "?" in endpoint else "?"
        return f"{endpoint}{separator}continuationToken={token}", None
    return endpoint, {"continuationToken": token}


def list_all(endpoint: str) -> list[dict[str, Any]]:
    """Read every page, rejecting malformed or repeated continuation tokens."""
    existing_keys = {part.partition("=")[0] for part in endpoint.partition("?")[2].split("&")}
    if "continuationToken" in existing_keys:
        raise ValueError("List endpoints cannot include a continuation token.")
    result: list[dict[str, Any]] = []
    seen = set()
    params = None
    current = endpoint
    while True:
        response = get_with_retries(current, params=params)
        body = require(response, {200}, f"List {endpoint}")
        if not isinstance(body, dict) or not isinstance(body.get("value"), list):
            raise RuntimeError(f"List {endpoint} returned an invalid page.")
        values = body["value"]
        if not all(isinstance(value, dict) for value in values):
            raise RuntimeError(f"List {endpoint} returned an invalid item.")
        result.extend(values)
        token = body.get("continuationToken")
        if token is None:
            return result
        if not isinstance(token, str) or not token or token in seen:
            raise RuntimeError(f"List {endpoint} returned an invalid continuation token.")
        seen.add(token)
        if len(seen) > 1000:
            raise RuntimeError(f"List {endpoint} exceeded the pagination limit.")
        current, params = _continuation_request(endpoint, token)


def operation_id(response: Response) -> str:
    """Validate the operation ID without following a server-supplied URL."""
    values = operation_header_values(response)
    value = values[0] if values else ""
    try:
        return canonical_id(value)
    except ValueError:
        raise RuntimeError("Fabric did not return a valid long-running operation ID.") from None


def operation_header_values(response: Response) -> list[str]:
    """Return case-insensitive operation ID headers, rejecting conflicting duplicates."""
    values = [value for key, value in response.headers.items() if key.lower() == "x-ms-operation-id"]
    if len(set(values)) > 1:
        raise RuntimeError("Fabric returned conflicting operation ID headers.")
    return values


def validate_operation(response: Response, identifier: str) -> None:
    """Reject explicit operation identifiers that do not match the recorded operation."""
    identifiers = operation_header_values(response)
    location = response.headers.get("location")
    if location is not None:
        if not isinstance(location, str):
            raise RuntimeError("Fabric returned an invalid operation Location.")
        parts = urlsplit(location).path.rstrip("/").split("/")
        if "operations" in parts:
            index = parts.index("operations")
            if len(parts) not in (index + 2, index + 3) or (len(parts) == index + 3 and parts[-1] != "result"):
                raise RuntimeError("Fabric returned an invalid operation Location.")
            identifiers.append(parts[index + 1])
    if isinstance(response.body, dict) and "operationId" in response.body:
        identifiers.append(response.body["operationId"])
    for value in identifiers:
        try:
            if canonical_id(value) != identifier:
                raise RuntimeError("Fabric returned a conflicting operation ID.")
        except (ValueError, TypeError):
            raise RuntimeError("Fabric returned an invalid operation ID.") from None


def wait_operation(
    identifier: str,
    *,
    timeout: float = 1800,
    on_delay: Callable[[int], None] | None = None,
    before_read: Callable[[], None] | None = None,
    read_failed: Callable[[], None] | None = None,
) -> None:
    """Wait for a Fabric LRO, including the mandatory telemetry header on every poll."""
    identifier = canonical_id(identifier)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if before_read is not None:
            before_read()
        try:
            response = get_with_retries(
                f"operations/{identifier}",
                timeout=max(0, deadline - time.monotonic()),
                on_delay=on_delay,
                before_retry=before_read,
                validate_response=lambda response: validate_operation(response, identifier),
            )
        except (TimeoutError, OSError, ReadTransportError, KeyboardInterrupt):
            if read_failed:
                read_failed()
            raise
        validate_operation(response, identifier)
        body = require(response, {200}, "Fabric operation status")
        status = operation_status(body)
        if status == "Succeeded":
            return
        delay = retry_after(response)
        if on_delay:
            on_delay(delay)
        wait_delay(delay, deadline)
    raise TimeoutError(f"Fabric operation {identifier} did not finish within {timeout:g} seconds.")
