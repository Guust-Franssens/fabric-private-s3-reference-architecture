"""
purpose: run the OpenMetadata Power BI connector and audit column lineage, inside the OpenMetadata ingestion container
usage:   python3 powerbi_ingest.py ingest --workspace-name NAME [--service-name inventory_powerbi]
         python3 powerbi_ingest.py trace --metric "Suggested Units" [--json]
         python3 powerbi_ingest.py cleanup [--service-name inventory_powerbi]

Started by scripts.om_powerbi on the lab VM; it is not meant to be run by hand. It needs only the standard library
plus the `metadata` package that the ingestion image ships. Secrets arrive as environment variables
(POWERBI_TENANT_ID, POWERBI_CLIENT_ID, POWERBI_CLIENT_SECRET, OM_ADMIN_PASSWORD) and are never printed.
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import re
import sys
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

SERVICE_NAME = "inventory_powerbi"
DB_SERVICE_PREFIX = "inventory_lakehouse"
OM_URL = os.environ.get("OM_URL", "http://openmetadata-server:8585")
ADMIN_EMAIL = "admin@open-metadata.org"
MAX_DEPTH = 12
WORKSPACE_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9 _-]*")
SOURCE_TYPES = {"container"}


class OpenMetadataError(RuntimeError):
    """A failed call; the message holds the method, path and status, never a credential."""

    def __init__(self, message: str, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status


class Client:
    """A tiny OpenMetadata REST client that logs in as the admin once."""

    def __init__(self, url: str = OM_URL, password: str | None = None) -> None:
        self.url = url.rstrip("/")
        secret = password or os.environ["OM_ADMIN_PASSWORD"]
        encoded = base64.b64encode(secret.encode("utf-8")).decode("ascii")
        self.token = self._send("POST", "/api/v1/users/login", {"email": ADMIN_EMAIL, "password": encoded}, auth=False)[
            "accessToken"
        ]

    def _send(self, method: str, path: str, body: Any = None, auth: bool = True) -> Any:
        data = None if body is None else json.dumps(body).encode("utf-8")
        request = urllib.request.Request(f"{self.url}{path}", data=data, method=method)
        request.add_header("Content-Type", "application/json")
        if auth:
            request.add_header("Authorization", f"Bearer {self.token}")
        try:
            with urllib.request.urlopen(request, timeout=60) as response:  # noqa: S310 - fixed in-cluster URL
                payload = response.read()
        except urllib.error.HTTPError as error:
            raise OpenMetadataError(f"{method} {path} returned HTTP {error.code}", error.code) from None
        except urllib.error.URLError:
            raise OpenMetadataError(f"{method} {path} failed: connection error") from None
        return json.loads(payload) if payload else None

    def get(self, path: str, **params: Any) -> Any:
        """GET a path with query parameters."""
        query = f"?{urllib.parse.urlencode(params)}" if params else ""
        return self._send("GET", f"{path}{query}")

    def get_or_none(self, path: str, **params: Any) -> Any:
        """GET, with None for a 404."""
        try:
            return self.get(path, **params)
        except OpenMetadataError as error:
            if error.status == 404:
                return None
            raise

    def delete(self, path: str) -> None:
        """DELETE a path."""
        self._send("DELETE", path)


def workflow_config(settings: dict[str, str], token: str, url: str = OM_URL) -> dict[str, Any]:
    """The connector workflow: admin scanner API, data models and measures on, lineage matched in one database service.

    The workspace filter is an exact-match regex. The connector pastes the text between ^ and $ into an OData
    `name eq '...'` filter, so it must be a plain name: escaping would make the server-side filter match nothing.
    """
    if not WORKSPACE_NAME.fullmatch(settings["workspace_name"]):
        raise ValueError("The workspace name may only hold letters, digits, spaces, hyphens and underscores.")
    return {
        "source": {
            "type": "powerbi",
            "serviceName": settings["service_name"],
            "serviceConnection": {
                "config": {
                    "type": "PowerBI",
                    "clientId": settings["client_id"],
                    "clientSecret": settings["client_secret"],
                    "tenantId": settings["tenant_id"],
                    "useAdminApis": True,
                }
            },
            "sourceConfig": {
                "config": {
                    "type": "DashboardMetadata",
                    "lineageInformation": {"dbServicePrefixes": [settings["db_service_prefix"]]},
                    "includeDataModels": True,
                    "includeMetrics": True,
                    "includeOwners": False,
                    "includeTags": False,
                    "markDeletedDashboards": False,
                    "markDeletedDataModels": False,
                    "markDeletedCharts": False,
                    "projectFilterPattern": {"includes": [f"^{settings['workspace_name']}$"]},
                }
            },
        },
        "sink": {"type": "metadata-rest", "config": {}},
        "workflowConfig": {
            "loggerLevel": "INFO",
            "openMetadataServerConfig": {
                "hostPort": f"{url.rstrip('/')}/api",
                "authProvider": "openmetadata",
                "securityConfig": {"jwtToken": token},
            },
        },
    }


def owned_by(service: dict[str, Any] | None, client_id: str) -> bool:
    """A dashboard service is ours only if it is a Power BI service wired to our scanner application."""
    config = ((service or {}).get("connection") or {}).get("config") or {}
    return bool(service) and service.get("serviceType") == "PowerBI" and config.get("clientId") == client_id


def ingest(client: Client, settings: dict[str, str]) -> int:
    """Run the connector once; stop without writing when the service name is taken by something that is not ours."""
    existing = client.get_or_none(f"/api/v1/services/dashboardServices/name/{settings['service_name']}")
    if existing and not owned_by(existing, settings["client_id"]):
        print(f"STOP: a dashboard service named {settings['service_name']} exists and is not ours.", file=sys.stderr)
        return 2
    from metadata.workflow.metadata import MetadataWorkflow  # pylint: disable=import-outside-toplevel,import-error

    workflow = MetadataWorkflow.create(workflow_config(settings, client.token))
    try:
        workflow.execute()
        workflow.print_status()
        workflow.raise_from_status()
    except Exception as error:  # pylint: disable=broad-exception-caught
        print(f"STOP: the ingestion reported {type(error).__name__}; see the status above.", file=sys.stderr)
        return 1
    finally:
        workflow.stop()
    return 0


def cleanup(client: Client, service_name: str, client_id: str) -> int:
    """Delete our Power BI service and everything ingested under it, after proving it is ours."""
    service = client.get_or_none(f"/api/v1/services/dashboardServices/name/{service_name}")
    if service is None:
        print("nothing to delete")
        return 0
    if not owned_by(service, client_id):
        print(f"STOP: {service_name} is not wired to our scanner application; left in place.", file=sys.stderr)
        return 2
    client.delete(f"/api/v1/services/dashboardServices/{service['id']}?recursive=true&hardDelete=true")
    print(f"deleted dashboard service {service_name}")
    return 0


def _ref_id(value: Any) -> str:
    """An edge end is a UUID string or a reference object."""
    return value["id"] if isinstance(value, dict) else str(value)


def fetch_upstream(client: Client, entity: dict[str, Any]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """One hop upstream of an entity: the references the server returned and the edges that end at it."""
    data = client.get(f"/api/v1/lineage/{entity['type']}/{entity['id']}", upstreamDepth=1, downstreamDepth=0) or {}
    edges = [edge for edge in data.get("upstreamEdges") or [] if _ref_id(edge["toEntity"]) == entity["id"]]
    return [*(data.get("nodes") or []), *([data["entity"]] if data.get("entity") else [])], edges


def collect(client: Client, root: dict[str, Any]) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]]]:
    """Walk the lineage one hop at a time (the server caps depth) and return every entity and edge found."""
    entities = {root["id"]: root}
    edges: dict[tuple[str, str], dict[str, Any]] = {}
    frontier, depth = [root], 0
    while frontier and depth < MAX_DEPTH:
        next_frontier = []
        for entity in frontier:
            nodes, found = fetch_upstream(client, entity)
            for node in nodes:
                entities.setdefault(node["id"], node)
            for edge in found:
                key = (_ref_id(edge["fromEntity"]), _ref_id(edge["toEntity"]))
                if key not in edges:
                    edges[key] = edge
                    if key[0] in entities:
                        next_frontier.append(entities[key[0]])
        frontier, depth = next_frontier, depth + 1
    return entities, list(edges.values())


def owner_of(column: str, entities: dict[str, dict[str, Any]]) -> dict[str, Any] | None:
    """The entity whose fully qualified name is the column's name or its longest prefix (a metric is its own column)."""
    name = column
    matches = [
        e
        for e in entities.values()
        if e.get("fullyQualifiedName")
        and (name == e["fullyQualifiedName"] or name.startswith(e["fullyQualifiedName"] + "."))
    ]
    return max(matches, key=lambda e: len(e["fullyQualifiedName"]), default=None)


def _column_graph(
    entities: dict[str, dict[str, Any]], edges: list[dict[str, Any]], root_id: str
) -> tuple[dict[str, list[tuple[str, dict[str, Any]]]], dict[str, list[str]], list[str]]:
    """Column edges by target column, table-level upstream names by entity, and the root's own columns."""
    incoming: dict[str, list[tuple[str, dict[str, Any]]]] = {}
    table_level_in: dict[str, list[str]] = {}
    roots: set[str] = set()
    for edge in edges:
        target, source = _ref_id(edge["toEntity"]), _ref_id(edge["fromEntity"])
        table_level_in.setdefault(target, []).append(entities.get(source, {}).get("fullyQualifiedName", source))
        for pair in (edge.get("lineageDetails") or {}).get("columnsLineage") or []:
            if target == root_id:
                roots.add(pair["toColumn"])
            for origin in pair.get("fromColumns") or []:
                incoming.setdefault(pair["toColumn"], []).append((origin, pair))
    return incoming, table_level_in, sorted(roots)


def analyse(entities: dict[str, dict[str, Any]], edges: list[dict[str, Any]], root_id: str) -> dict[str, Any]:
    """Follow column edges upstream from the root; report the chain, where it ends and where it is table-level only."""
    incoming, table_level_in, roots = _column_graph(entities, edges, root_id)
    lines: list[str] = []
    sources: set[str] = set()
    breaks: list[dict[str, str]] = []
    visited: set[str] = set()

    def walk(column: str, depth: int) -> None:
        owner = owner_of(column, entities) or {}
        kind = owner.get("type", "?")
        lines.append(f"{'  ' * depth}{'<- ' if depth else ''}{kind}: {column}")
        if column in visited:
            return
        visited.add(column)
        if column in incoming:
            for origin, pair in incoming[column]:
                walk(origin, depth + 1)
                if pair.get("function"):
                    lines.append(f"{'  ' * (depth + 1)}   via: {pair['function']}")
        elif kind in SOURCE_TYPES:
            sources.add(column)
        else:
            upstream = table_level_in.get(owner.get("id", ""), [])
            reason = f"table-level lineage only, from {', '.join(sorted(set(upstream)))}" if upstream else "no upstream"
            breaks.append({"column": column, "entity": owner.get("fullyQualifiedName", "?"), "reason": reason})

    for column in roots:
        walk(column, 0)
    return {
        "root": entities[root_id].get("fullyQualifiedName"),
        "root_columns": roots,
        "reaches_source": bool(sources),
        "complete": bool(sources) and not breaks,
        "source_columns": sorted(sources),
        "breaks": breaks,
        "lines": lines,
    }


def trace(client: Client, metric: str, as_json: bool) -> int:
    """Print the column chain of one Metric back to its source columns; exit 1 when no chain reaches a raw source."""
    found = client.get("/api/v1/metrics", limit=1000)["data"]
    matches = [m for m in found if m.get("name") == metric or m.get("displayName") == metric]
    if len(matches) != 1:
        print(f"STOP: {len(matches)} metrics match {metric!r}; expected exactly one.", file=sys.stderr)
        return 2
    root = {"id": matches[0]["id"], "type": "metric", "fullyQualifiedName": matches[0]["fullyQualifiedName"]}
    entities, edges = collect(client, root)
    report = analyse(entities, edges, root["id"])
    print(json.dumps(report, indent=2) if as_json else "\n".join(report["lines"]))
    for item in report["breaks"]:
        print(f"BREAK at {item['column']}: {item['reason']}", file=sys.stderr)
    if not report["root_columns"]:
        print("BREAK: the metric has no column-level lineage at all.", file=sys.stderr)
    elif report["complete"]:
        print("OK: every branch reaches a raw source column.", file=sys.stderr)
    else:
        print("INCOMPLETE: not every branch reaches a raw source column.", file=sys.stderr)
    return 0 if report["complete"] else 1


def settings_from_environment(args: argparse.Namespace) -> dict[str, str]:
    """Secrets come from the environment only."""
    return {
        "tenant_id": os.environ["POWERBI_TENANT_ID"],
        "client_id": os.environ["POWERBI_CLIENT_ID"],
        "client_secret": os.environ.get("POWERBI_CLIENT_SECRET", ""),
        "service_name": args.service_name,
        "db_service_prefix": getattr(args, "db_prefix", DB_SERVICE_PREFIX),
        "workspace_name": getattr(args, "workspace_name", ""),
    }


def main(argv: list[str] | None = None) -> int:
    """Entry point."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    run = sub.add_parser("ingest")
    run.add_argument("--workspace-name", required=True)
    run.add_argument("--db-prefix", default=DB_SERVICE_PREFIX)
    run.add_argument("--service-name", default=SERVICE_NAME)
    drop = sub.add_parser("cleanup")
    drop.add_argument("--service-name", default=SERVICE_NAME)
    follow = sub.add_parser("trace")
    follow.add_argument("--metric", required=True)
    follow.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)
    client = Client()
    if args.command == "trace":
        return trace(client, args.metric, args.json)
    settings = settings_from_environment(args)
    if args.command == "cleanup":
        return cleanup(client, args.service_name, settings["client_id"])
    return ingest(client, settings)


if __name__ == "__main__":
    sys.exit(main())
