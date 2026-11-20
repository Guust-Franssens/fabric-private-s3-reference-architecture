"""Verify Fabric CLI transport, telemetry and asynchronous polling."""

import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib.parse import parse_qs, urlencode, urlsplit
from uuid import uuid4

import pytest

from scripts import fabric_api


def _skill_header(command: list[str]) -> str | None:
    headers = dict(entry.split("=", 1) for entry in command[command.index("--headers") + 1].split(","))
    return headers.get("x-ms-fabric-skill")


def test_fab_request_sends_telemetry_and_removes_payload(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Every request uses the Fabric skill header and a short-lived local body file."""
    cache = tmp_path / ".cache"
    cache.mkdir()
    monkeypatch.setattr(fabric_api, "ROOT", tmp_path)
    calls = []

    def fake_run(command: list[str], **_kwargs: Any) -> Any:
        calls.append(command)
        input_path = Path(command[command.index("--input") + 1])
        assert json.loads(input_path.read_text(encoding="utf-8")) == {"displayName": "example"}
        response = {
            "status": "Success",
            "result": {"data": [{"status_code": 201, "headers": {"X-MS-Operation-ID": str(uuid4())}, "text": {}}]},
        }
        return type("Result", (), {"returncode": 0, "stdout": json.dumps(response), "stderr": ""})()

    monkeypatch.setattr(fabric_api.subprocess, "run", fake_run)
    response = fabric_api.request("post", "workspaces", {"displayName": "example"})
    assert response.status == 201
    assert "x-ms-operation-id" in response.headers
    assert _skill_header(calls[0]) == "e2e-medallion-architecture"
    assert not list(cache.glob("fabric-request-*.json"))


def test_response_parser_rejects_conflicting_case_variant_operation_ids() -> None:
    """Case-insensitive duplicate operation headers cannot silently select one value."""
    first, second = str(uuid4()), str(uuid4())
    envelope = {
        "status": "Success",
        "result": {
            "data": [
                {
                    "status_code": 202,
                    "headers": {"x-ms-operation-id": first, "X-MS-Operation-ID": second},
                    "text": None,
                }
            ]
        },
    }

    with pytest.raises(RuntimeError, match="conflicting operation ID headers"):
        fabric_api._parse_response(json.dumps(envelope))  # pylint: disable=protected-access


@pytest.mark.parametrize(("body", "expected"), [("", None), ("unexpected text", "unexpected text")])
def test_response_parser_preserves_bodyless_async_response(body: str, expected: str | None) -> None:
    """A bodyless accepted response is distinct from unexpected nonempty text."""
    envelope = {
        "status": "Success",
        "result": {"data": [{"status_code": 202, "headers": {"x-ms-operation-id": str(uuid4())}, "text": body}]},
    }

    response = fabric_api._parse_response(json.dumps(envelope))  # pylint: disable=protected-access

    assert response.status == 202
    assert response.body == expected


def test_safe_get_retries_throttling_and_honors_retry_after(monkeypatch: pytest.MonkeyPatch) -> None:
    """GET retries use the advertised delay and stop once a usable response arrives."""
    responses = iter(
        [
            fabric_api.Response(429, {"retry-after": "2"}, {"errorCode": "TooManyRequests"}),
            fabric_api.Response(200, {}, {"value": []}),
        ]
    )
    calls = []
    sleeps = []

    def fake_request(method: str, endpoint: str) -> fabric_api.Response:
        calls.append((method, endpoint))
        return next(responses)

    monkeypatch.setattr(fabric_api, "request", fake_request)
    monkeypatch.setattr(fabric_api.time, "sleep", sleeps.append)

    response = fabric_api.get_with_retries("capacities")

    assert response.status == 200
    assert calls == [("get", "capacities")] * 2
    assert sleeps == [2]


def test_capacity_listing_retries_before_workspace_creation(monkeypatch: pytest.MonkeyPatch) -> None:
    """Capacity inventory can recover from a transient 429 before any workspace state exists."""
    responses = iter(
        [
            fabric_api.Response(429, {"retry-after": "1"}, {}),
            fabric_api.Response(200, {}, {"value": [{"id": "capacity"}]}),
        ]
    )
    calls = []

    def fake_request(method: str, endpoint: str) -> fabric_api.Response:
        calls.append((method, endpoint))
        return next(responses)

    monkeypatch.setattr(fabric_api, "request", fake_request)
    monkeypatch.setattr(fabric_api.time, "sleep", lambda _delay: None)

    assert fabric_api.list_all("capacities") == [{"id": "capacity"}]
    assert calls == [("get", "capacities")] * 2


def test_safe_get_retry_limit_is_bounded(monkeypatch: pytest.MonkeyPatch) -> None:
    """Repeated throttling cannot turn a safe-read retry into an unbounded loop."""
    calls = []
    sleeps = []

    def fake_request(method: str, endpoint: str) -> fabric_api.Response:
        calls.append((method, endpoint))
        return fabric_api.Response(429, {"retry-after": "0"}, {})

    monkeypatch.setattr(fabric_api, "request", fake_request)
    monkeypatch.setattr(fabric_api.time, "sleep", sleeps.append)

    with pytest.raises(fabric_api.RetryLater):
        fabric_api.get_with_retries("capacities")

    assert len(calls) == fabric_api.MAX_GET_RETRIES + 1
    assert sleeps == [0] * fabric_api.MAX_GET_RETRIES


@pytest.mark.parametrize("endpoint", ["https://example.com/api", "../workspaces", "/workspaces"])
def test_fab_rejects_non_fabric_targets(endpoint: str) -> None:
    """No caller can use the authenticated CLI request for an external or relative-parent URL."""
    with pytest.raises(ValueError):
        fabric_api.request("get", endpoint)


def test_lists_all_pages_and_rejects_repeated_token(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pagination must not silently omit items or loop indefinitely."""
    calls = []

    def fake_request(_method: str, endpoint: str, *, params: dict[str, str] | None = None) -> fabric_api.Response:
        calls.append((endpoint, params))
        if params is None:
            return fabric_api.Response(200, {}, {"value": [{"id": "first"}], "continuationToken": "next+page"})
        return fabric_api.Response(200, {}, {"value": [{"id": "second"}]})

    monkeypatch.setattr(fabric_api, "request", fake_request)
    assert [item["id"] for item in fabric_api.list_all("workspaces")] == ["first", "second"]
    assert calls[1] == ("workspaces", {"continuationToken": "next+page"})
    monkeypatch.setattr(
        fabric_api,
        "request",
        lambda *_args, **_kwargs: fabric_api.Response(200, {}, {"value": [], "continuationToken": "same"}),
    )
    with pytest.raises(RuntimeError, match="continuation token"):
        fabric_api.list_all("workspaces")


@pytest.mark.parametrize(
    "token",
    [
        "next+page/=",
        "already%2Bencoded%3D",
        "a&b=c",
        "trailing &",
        "unicode-ø/+=",
        "comma,token",
        " leading",
        "trailing ",
        "ends-with-quote'",
        'equals=trailing-quote"',
    ],
)
def test_pagination_passes_opaque_tokens_through_fab_transport(monkeypatch: pytest.MonkeyPatch, token: str) -> None:
    """Model fab 1.8's actual URI/--params parsing and its final URL encoding."""
    seen = []

    def fake_run(command: list[str], **_kwargs: Any) -> Any:
        assert _skill_header(command) == "e2e-medallion-architecture"
        endpoint = command[2]
        params = {}
        if "--params" in command:
            for entry in command[command.index("--params") + 1].strip("\"'").split(","):
                key, value = map(str.strip, entry.split("=", 1))
                params[key] = value
        path, _, query = endpoint.partition("?")
        if query:
            for entry in query.split("?")[0].split("&"):
                key, value = entry.split("=")
                params[key] = value
        url = f"{path}?{urlencode(params)}" if params else path
        received = parse_qs(urlsplit(url).query, keep_blank_values=True).get("continuationToken", [None])[0]
        seen.append((url, received))
        if received is None:
            status, body = 200, {"value": [{"id": "first"}], "continuationToken": token}
        elif received == token:
            status, body = 200, {"value": [{"id": "second"}]}
        else:
            status, body = 400, {"message": "invalid continuation token"}
        envelope = {"status": "Success", "result": {"data": [{"status_code": status, "headers": {}, "text": body}]}}
        return SimpleNamespace(returncode=0, stdout=json.dumps(envelope), stderr="")

    monkeypatch.setattr(fabric_api.subprocess, "run", fake_run)
    assert [item["id"] for item in fabric_api.list_all("workspaces?type=Lakehouse")] == ["first", "second"]
    assert seen[-1][1] == token


@pytest.mark.parametrize("token", ["has,comma=", " leading=", "trailing& ", "has,comma?value", "nul\x00token"])
def test_pagination_rejects_tokens_fab_params_cannot_represent(monkeypatch: pytest.MonkeyPatch, token: str) -> None:
    """Fail closed rather than let fab's parameter parser mutate an opaque token."""
    calls = []

    def fake_run(command: list[str], **_kwargs: Any) -> Any:
        calls.append(command)
        if len(calls) != 1:
            raise AssertionError("A mutated continuation token was forwarded to fab")
        body = {"value": [], "continuationToken": token}
        envelope = {"status": "Success", "result": {"data": [{"status_code": 200, "headers": {}, "text": body}]}}
        return SimpleNamespace(returncode=0, stdout=json.dumps(envelope), stderr="")

    monkeypatch.setattr(fabric_api.subprocess, "run", fake_run)
    with pytest.raises(ValueError, match="continuation token"):
        fabric_api.list_all("workspaces")
    assert len(calls) == 1


def test_every_long_running_operation_poll_sends_skill_header(monkeypatch: pytest.MonkeyPatch) -> None:
    """Telemetry also reaches the CLI for every asynchronous-operation poll."""
    statuses = iter(["Running", "Succeeded"])
    calls = []

    def fake_run(command: list[str], **_kwargs: Any) -> Any:
        calls.append(command)
        body = {"status": next(statuses)}
        envelope = {"status": "Success", "result": {"data": [{"status_code": 200, "headers": {}, "text": body}]}}
        return SimpleNamespace(returncode=0, stdout=json.dumps(envelope), stderr="")

    monkeypatch.setattr(fabric_api.subprocess, "run", fake_run)
    monkeypatch.setattr(fabric_api.time, "sleep", lambda _seconds: None)
    fabric_api.wait_operation(str(uuid4()), timeout=10)
    assert len(calls) == 2
    assert all(_skill_header(call) == "e2e-medallion-architecture" for call in calls)


def test_long_running_operation_polls_to_success(monkeypatch: pytest.MonkeyPatch) -> None:
    """The operation status is polled until success and fails explicitly on terminal errors."""
    identifier = str(uuid4())
    statuses = iter(["Running", "Succeeded"])
    calls = []

    def fake_request(method: str, endpoint: str) -> fabric_api.Response:
        calls.append((method, endpoint))
        return fabric_api.Response(200, {"retry-after": "1"}, {"status": next(statuses)})

    monkeypatch.setattr(fabric_api, "request", fake_request)
    monkeypatch.setattr(fabric_api.time, "sleep", lambda _seconds: None)
    fabric_api.wait_operation(identifier, timeout=10)
    assert calls == [("get", f"operations/{identifier}")] * 2
    monkeypatch.setattr(
        fabric_api, "request", lambda *_args: fabric_api.Response(200, {}, {"status": "Failed", "error": "failed"})
    )
    with pytest.raises(RuntimeError, match="Failed"):
        fabric_api.wait_operation(identifier, timeout=1)


@pytest.mark.parametrize("status", ["Running", "Succeeded"])
def test_operation_error_cannot_be_accepted(status: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """A non-null error contradicts a non-failed operation state."""
    monkeypatch.setattr(
        fabric_api,
        "request",
        lambda *_args: fabric_api.Response(200, {}, {"status": status, "error": {"errorCode": "Failure"}}),
    )
    with pytest.raises(RuntimeError, match="error"):
        fabric_api.wait_operation(str(uuid4()))


def test_long_retry_after_stops_without_an_early_poll(monkeypatch: pytest.MonkeyPatch) -> None:
    """A delay longer than the timeout is recorded and never shortened."""
    calls = []
    delays = []
    monkeypatch.setattr(
        fabric_api,
        "request",
        lambda *args: calls.append(args) or fabric_api.Response(200, {"retry-after": "120"}, {"status": "Running"}),
    )
    monkeypatch.setattr(fabric_api.time, "sleep", lambda delay: pytest.fail(f"unexpected sleep {delay}"))
    with pytest.raises(TimeoutError):
        fabric_api.wait_operation(str(uuid4()), timeout=1, on_delay=delays.append)
    assert len(calls) == 1
    assert delays == [120]


@pytest.mark.parametrize("source", ["header", "location", "body"])
@pytest.mark.parametrize("http_status", [200, 429])
def test_operation_poll_rejects_conflicting_identifiers(
    source: str, http_status: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A succeeded status cannot authorize a different operation."""
    identifier, other = str(uuid4()), str(uuid4())
    headers: dict[str, str] = {}
    body = {"status": "Succeeded"}
    if source == "header":
        headers["x-ms-operation-id"] = other
    elif source == "location":
        headers["location"] = f"https://api.fabric.microsoft.com/v1/operations/{other}/result"
    else:
        body["operationId"] = other
    monkeypatch.setattr(fabric_api, "request", lambda *_args: fabric_api.Response(http_status, headers, body))
    with pytest.raises(RuntimeError, match="operation ID"):
        fabric_api.wait_operation(identifier)


def test_succeeded_operation_poll_rejects_case_variant_conflicting_header(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A succeeded poll cannot be accepted when a case-variant header names another operation."""
    identifier, other = str(uuid4()), str(uuid4())
    response = fabric_api.Response(200, {"X-MS-Operation-ID": other}, {"status": "Succeeded"})
    monkeypatch.setattr(fabric_api, "request", lambda *_args: response)

    with pytest.raises(RuntimeError, match="operation ID"):
        fabric_api.wait_operation(identifier)


def test_operation_poll_retries_429_with_retry_after(monkeypatch: pytest.MonkeyPatch) -> None:
    """A transient throttled poll retries the same operation after the full advertised delay."""
    identifier = str(uuid4())
    responses = iter(
        [
            fabric_api.Response(429, {"retry-after": "3"}, {}),
            fabric_api.Response(200, {}, {"status": "Succeeded"}),
        ]
    )
    calls = []
    sleeps = []

    def fake_request(method: str, endpoint: str) -> fabric_api.Response:
        calls.append((method, endpoint))
        return next(responses)

    monkeypatch.setattr(fabric_api, "request", fake_request)
    monkeypatch.setattr(fabric_api.time, "sleep", sleeps.append)

    fabric_api.wait_operation(identifier, timeout=10)

    assert calls == [("get", f"operations/{identifier}")] * 2
    assert sleeps == [3]
