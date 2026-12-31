"""
purpose: a small, secret-safe REST client for the OpenMetadata server (idempotent create-or-update helpers)
usage:   imported by the governance tasks; they run inside the OpenMetadata ingestion container
"""

from __future__ import annotations

import base64
import json
import os
import time
from typing import Any
from urllib.parse import quote

import requests

ADMIN_EMAIL = "admin@open-metadata.org"
TIMEOUT = 60


class OpenMetadataError(RuntimeError):
    """A failed OpenMetadata call; the message holds the method, path and status, never a credential."""


class OpenMetadata:
    """Logs in as the admin once and sends JSON requests with a short retry for transient 5xx or connection errors."""

    def __init__(self, url: str | None = None, password: str | None = None, email: str = ADMIN_EMAIL) -> None:
        self.url = (url or os.environ["OM_URL"]).rstrip("/")
        secret = password or os.environ["OM_ADMIN_PASSWORD"]
        self._http = requests.Session()
        encoded = base64.b64encode(secret.encode("utf-8")).decode("ascii")
        response = self._http.post(
            f"{self.url}/api/v1/users/login", json={"email": email, "password": encoded}, timeout=TIMEOUT
        )
        if response.status_code != 200:
            raise OpenMetadataError(f"OpenMetadata login failed with HTTP {response.status_code}.")
        self._http.headers["Authorization"] = f"Bearer {response.json()['accessToken']}"

    def request(
        self,
        method: str,
        path: str,
        body: Any = None,
        params: dict[str, Any] | None = None,
        ok: tuple[int, ...] = (200, 201),
    ) -> Any:
        """Send one request and return the decoded JSON (None for an empty body)."""
        last = "no response"
        for attempt in range(3):
            try:
                response = self._http.request(method, f"{self.url}{path}", json=body, params=params, timeout=TIMEOUT)
            except requests.ConnectionError:
                last = "connection error"
            else:
                if response.status_code in ok:
                    return response.json() if response.content else None
                if response.status_code < 500:
                    raise OpenMetadataError(
                        f"{method} {path} returned HTTP {response.status_code}: {_detail(response)}"
                    )
                last = f"HTTP {response.status_code}"
            time.sleep(2 * (attempt + 1))
        raise OpenMetadataError(f"{method} {path} failed: {last}.")

    def get(self, path: str, **params: Any) -> Any:
        """GET a path with query parameters."""
        return self.request("GET", path, params=params or None)

    def list_all(self, path: str, **params: Any) -> list[Any]:
        """Every item of a paged collection, following the `after` cursor."""
        items: list[Any] = []
        after = None
        while True:
            page = self.request("GET", path, params={**params, "limit": 100, **({"after": after} if after else {})})
            items += page["data"]
            after = (page.get("paging") or {}).get("after")
            if not after:
                return items

    def put(self, path: str, body: Any) -> Any:
        """Create or update (OpenMetadata's PUT is idempotent for entity collections)."""
        return self.request("PUT", path, body)

    def patch(self, path: str, operations: list[dict[str, Any]]) -> Any:
        """Apply a JSON Patch to one entity (used for owners, domains, descriptions and tags)."""
        response = self._http.patch(
            f"{self.url}{path}",
            data=json.dumps(operations),
            headers={"Content-Type": "application/json-patch+json"},
            timeout=TIMEOUT,
        )
        if response.status_code != 200:
            raise OpenMetadataError(f"PATCH {path} returned HTTP {response.status_code}: {_detail(response)}")
        return response.json()

    def find(self, path: str, fqn: str, fields: str | None = None) -> Any | None:
        """Look an entity up by fully qualified name; None when it does not exist."""
        try:
            return self.request(
                "GET", f"{path}/name/{quote(fqn, safe='')}", params={"fields": fields} if fields else None
            )
        except OpenMetadataError as error:
            if "HTTP 404" in str(error):
                return None
            raise


def _detail(response: requests.Response) -> str:
    try:
        message = response.json().get("message", "")
    except ValueError:
        message = response.text
    return str(message)[:300]
