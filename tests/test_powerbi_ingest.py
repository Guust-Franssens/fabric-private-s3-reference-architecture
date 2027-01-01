"""The connector config is narrow, a service is deleted only when ours, and the column trace is honest."""

import io
import sys
import types
import urllib.error

import pytest

from infra import powerbi_ingest

SETTINGS = {
    "tenant_id": "tenant",
    "client_id": "client-id",
    "client_secret": "s3cret",
    "service_name": "inventory_powerbi",
    "db_service_prefix": "inventory_lakehouse",
    "workspace_name": "Inventory-Replenishment Lab",
}

METRIC = {"id": "m", "type": "metric", "fullyQualifiedName": "inventory_powerbi.metric"}
MODEL = {"id": "dm", "type": "dashboardDataModel", "fullyQualifiedName": "inventory_powerbi.model"}
GOLD = {"id": "g", "type": "table", "fullyQualifiedName": "inventory_lakehouse.inventory.gold.gd_fct_replenishment"}
SILVER = {"id": "s", "type": "table", "fullyQualifiedName": "inventory_lakehouse.inventory.silver.sl_inventory"}
BRONZE = {"id": "b", "type": "table", "fullyQualifiedName": "inventory_lakehouse.inventory.bronze.br_inventory_stock"}
RAW = {"id": "r", "type": "container", "fullyQualifiedName": "inventory_s3.raw.stock.csv"}
ENTITIES = {item["id"]: item for item in (METRIC, MODEL, GOLD, SILVER, BRONZE, RAW)}


def edge(source, target, *pairs):
    """An edge with column pairs (from columns, to column); no pairs means table-level lineage only."""
    columns = [
        {"fromColumns": [f"{source['fullyQualifiedName']}.{name}" for name in origins], "toColumn": to}
        for origins, to in pairs
    ]
    details = {"columnsLineage": columns} if columns else {}
    return {"fromEntity": source["id"], "toEntity": target["id"], "lineageDetails": details}


def full_chain():
    """Raw CSV column to measure, with a fan-in at the Gold column."""
    return [
        edge(MODEL, METRIC, (["gd_fct_replenishment.suggested_units"], METRIC["fullyQualifiedName"])),
        edge(
            GOLD,
            MODEL,
            (["suggested_units"], "inventory_powerbi.model.gd_fct_replenishment.suggested_units"),
        ),
        edge(
            SILVER,
            GOLD,
            (["on_hand_units", "target_stock_units"], f"{GOLD['fullyQualifiedName']}.suggested_units"),
        ),
        edge(
            BRONZE,
            SILVER,
            (["on_hand_units"], f"{SILVER['fullyQualifiedName']}.on_hand_units"),
            (["target_stock_units"], f"{SILVER['fullyQualifiedName']}.target_stock_units"),
        ),
        edge(
            RAW,
            BRONZE,
            (["on_hand_units"], f"{BRONZE['fullyQualifiedName']}.on_hand_units"),
            (["target_stock_units"], f"{BRONZE['fullyQualifiedName']}.target_stock_units"),
        ),
    ]


def test_column_names_are_attributed_to_the_entity_with_the_longest_matching_name():
    """Column FQNs under a model are attributed to the model; unknown names have no owner."""
    assert powerbi_ingest.owner_of("inventory_powerbi.model.gd_fct_replenishment.suggested_units", ENTITIES) == MODEL
    assert powerbi_ingest.owner_of("nothing.at.all", ENTITIES) is None


def test_a_full_chain_reaches_the_raw_source_without_breaks():
    """Measure, model, Gold, Silver, Bronze, raw file: every hop has column lineage."""
    report = powerbi_ingest.analyse(ENTITIES, full_chain(), "m")
    assert report["reaches_source"] is True and report["complete"] is True
    assert not report["breaks"]
    assert report["source_columns"] == [
        "inventory_s3.raw.stock.csv.on_hand_units",
        "inventory_s3.raw.stock.csv.target_stock_units",
    ]
    assert report["lines"][0] == "metric: inventory_powerbi.metric"
    assert any(line.strip().startswith("<- container: ") for line in report["lines"])


def test_a_chain_where_only_one_branch_reaches_the_source_is_incomplete():
    """Fan-in from two columns: one traced to the CSV, one table-level only, is not a complete trace."""
    edges = [item for item in full_chain() if item["fromEntity"] != "r"]
    edges.append(edge(RAW, BRONZE, (["on_hand_units"], f"{BRONZE['fullyQualifiedName']}.on_hand_units")))
    report = powerbi_ingest.analyse(ENTITIES, edges, "m")
    assert report["reaches_source"] is True and report["complete"] is False
    assert [item["column"] for item in report["breaks"]] == [f"{BRONZE['fullyQualifiedName']}.target_stock_units"]
    assert "table-level lineage only" in report["breaks"][0]["reason"]


def test_a_table_level_only_hop_is_reported_as_the_break():
    """Bronze to Silver without column pairs must not be presented as a full chain."""
    edges = [item for item in full_chain() if item["fromEntity"] not in {"r", "b"}]
    edges.append(edge(BRONZE, SILVER))
    report = powerbi_ingest.analyse(ENTITIES, edges, "m")
    assert report["reaches_source"] is False and report["complete"] is False
    reasons = {item["column"]: item["reason"] for item in report["breaks"]}
    assert "table-level lineage only" in reasons[f"{SILVER['fullyQualifiedName']}.on_hand_units"]
    assert BRONZE["fullyQualifiedName"] in reasons[f"{SILVER['fullyQualifiedName']}.on_hand_units"]


def test_a_gold_column_with_no_upstream_is_a_break():
    """Lineage that stops at Gold says so instead of claiming a source."""
    report = powerbi_ingest.analyse(ENTITIES, full_chain()[:2], "m")
    assert report["reaches_source"] is False
    assert report["breaks"][0]["reason"] == "no upstream"


def test_a_metric_without_column_lineage_has_no_root_columns():
    """A table-level edge into the metric means the measure is not column-traceable."""
    report = powerbi_ingest.analyse(ENTITIES, [edge(MODEL, METRIC)], "m")
    assert not report["root_columns"] and report["complete"] is False


class FakeLineageClient:  # pylint: disable=too-few-public-methods
    """Serves one hop per request, like a server that caps lineage depth."""

    def __init__(self, edges, metrics=None):
        self.edges = edges
        self.metrics = metrics or []
        self.requests = []

    def get(self, path, **params):
        """Return the edges ending at the requested entity plus some unrelated ones."""
        if path == "/api/v1/metrics":
            return {"data": self.metrics}
        assert params == {"upstreamDepth": 1, "downstreamDepth": 0}
        kind, identifier = path.rsplit("/", 2)[-2:]
        self.requests.append((kind, identifier))
        entity = ENTITIES[identifier]
        return {
            "entity": entity,
            "nodes": list(ENTITIES.values()),
            "upstreamEdges": [e for e in self.edges if e["toEntity"] in (identifier, "unrelated")],
        }


def test_collect_walks_one_hop_at_a_time_and_never_refetches():
    """Every entity upstream of the metric is requested exactly once, and edges ending elsewhere are ignored."""
    client = FakeLineageClient([*full_chain(), edge(RAW, {"id": "unrelated"})])
    entities, edges = powerbi_ingest.collect(client, METRIC)
    assert sorted(identifier for _, identifier in client.requests) == ["b", "dm", "g", "m", "r", "s"]
    assert len(edges) == 5 and set(entities) == set(ENTITIES)


def test_trace_exits_zero_only_for_a_complete_chain_and_demands_exactly_one_metric(capsys):
    """A complete chain is 0, an incomplete one 1, an ambiguous or unknown measure name 2."""
    found = [
        {"id": "m", "name": "abc", "displayName": "Suggested Units", "fullyQualifiedName": "inventory_powerbi.metric"}
    ]
    assert powerbi_ingest.trace(FakeLineageClient(full_chain(), found), "Suggested Units", False) == 0
    assert "OK: every branch" in capsys.readouterr().err
    assert powerbi_ingest.trace(FakeLineageClient(full_chain()[:2], found), "Suggested Units", False) == 1
    assert powerbi_ingest.trace(FakeLineageClient(full_chain(), found * 2), "Suggested Units", False) == 2
    assert powerbi_ingest.trace(FakeLineageClient(full_chain(), []), "Suggested Units", False) == 2


def test_the_workflow_reads_only_our_workspace_with_the_scanner_api_and_measures():
    """Admin APIs on, data models and metrics on, one workspace by exact name, lineage narrowed to one service."""
    config = powerbi_ingest.workflow_config(SETTINGS, "jwt")
    source = config["source"]
    assert source["serviceName"] == "inventory_powerbi"
    assert source["serviceConnection"]["config"]["useAdminApis"] is True
    pipeline = source["sourceConfig"]["config"]
    assert pipeline["includeDataModels"] and pipeline["includeMetrics"]
    assert pipeline["lineageInformation"] == {"dbServicePrefixes": ["inventory_lakehouse"]}
    assert pipeline["projectFilterPattern"] == {"includes": ["^Inventory-Replenishment Lab$"]}
    assert config["workflowConfig"]["openMetadataServerConfig"]["securityConfig"] == {"jwtToken": "jwt"}


# Field names of the OpenMetadata 2.1.2 schemas, which reject unknown keys (extra="forbid"):
# metadataIngestion/dashboardServiceMetadataPipeline and entity/services/connections/dashboard/powerBIConnection.
PIPELINE_FIELDS_2_1_2 = {
    "type", "lineageInformation", "dashboardFilterPattern", "chartFilterPattern", "dataModelFilterPattern",
    "projectFilterPattern", "queryParserConfig", "includeOwners", "markDeletedDashboards", "markDeletedDataModels",
    "markDeletedCharts", "includeTags", "includeDataModels", "includeMetrics", "includeCustomProperties",
    "includeDraftDashboard", "includeUsage", "overrideMetadata", "overrideLineage",
}  # fmt: skip
CONNECTION_FIELDS_2_1_2 = {
    "type", "clientId", "clientSecret", "tenantId", "apiURL", "authorityURI", "hostPort", "scope",
    "pagination_entity_per_page", "useAdminApis", "displayTableNameFromSource", "pbitFilesSource",
    "dashboardFilterPattern", "chartFilterPattern", "dataModelFilterPattern", "projectFilterPattern",
    "supportsMetadataExtraction",
}  # fmt: skip


def test_the_workflow_uses_only_keys_the_2_1_2_schemas_accept():
    """2.1.2 rejects unknown keys; a misplaced dbServicePrefixes once failed the first lab run after tests passed."""
    source = powerbi_ingest.workflow_config(SETTINGS, "jwt")["source"]
    assert set(source["sourceConfig"]["config"]) <= PIPELINE_FIELDS_2_1_2
    assert set(source["serviceConnection"]["config"]) <= CONNECTION_FIELDS_2_1_2
    assert set(source["sourceConfig"]["config"]["lineageInformation"]) == {"dbServicePrefixes"}


@pytest.mark.parametrize("name", ["Lab (1)", "it's", "a.b", "", "x*"])
def test_a_workspace_name_that_would_break_the_odata_filter_is_refused(name):
    """The connector pastes the name into an OData filter, so only plain names are accepted."""
    with pytest.raises(ValueError):
        powerbi_ingest.workflow_config({**SETTINGS, "workspace_name": name}, "jwt")


def test_a_service_is_ours_only_when_it_uses_our_scanner_application():
    """Name alone proves nothing; the connection's client ID does."""
    ours = {"serviceType": "PowerBI", "connection": {"config": {"clientId": "client-id"}}}
    assert powerbi_ingest.owned_by(ours, "client-id")
    assert not powerbi_ingest.owned_by({**ours, "serviceType": "Tableau"}, "client-id")
    assert not powerbi_ingest.owned_by(ours, "someone-else")
    assert not powerbi_ingest.owned_by(None, "client-id")


class FakeServiceClient:  # pylint: disable=too-few-public-methods
    """Answers the service lookup and records deletes."""

    def __init__(self, service):
        self.service = service
        self.deleted = []
        self.token = "jwt"

    def get_or_none(self, _path, **_params):
        """The service or None."""
        return self.service

    def delete(self, path):
        """Remember the delete."""
        self.deleted.append(path)


def test_cleanup_deletes_only_a_service_that_is_ours():
    """A same-named service wired to another application is left alone and reported."""
    foreign = {"id": "x", "serviceType": "PowerBI", "connection": {"config": {"clientId": "other"}}}
    client = FakeServiceClient(foreign)
    assert powerbi_ingest.cleanup(client, "inventory_powerbi", "client-id") == 2 and not client.deleted
    mine = {"id": "y", "serviceType": "PowerBI", "connection": {"config": {"clientId": "client-id"}}}
    client = FakeServiceClient(mine)
    assert powerbi_ingest.cleanup(client, "inventory_powerbi", "client-id") == 0
    assert client.deleted == ["/api/v1/services/dashboardServices/y?recursive=true&hardDelete=true"]
    assert powerbi_ingest.cleanup(FakeServiceClient(None), "inventory_powerbi", "client-id") == 0


def test_ingest_stops_before_running_when_the_service_name_is_taken(capsys):
    """A collision never reaches the workflow."""
    foreign = {"id": "x", "serviceType": "PowerBI", "connection": {"config": {"clientId": "other"}}}
    assert powerbi_ingest.ingest(FakeServiceClient(foreign), SETTINGS) == 2
    assert "is not ours" in capsys.readouterr().err


def test_deleted_assets_are_never_marked_deleted_by_a_scan():
    """A scan of one workspace must not soft-delete dashboards, models or charts it did not see."""
    config = powerbi_ingest.workflow_config(SETTINGS, "jwt")["source"]["sourceConfig"]["config"]
    for key in ("markDeletedDashboards", "markDeletedDataModels", "markDeletedCharts"):
        assert config[key] is False


def client_failing_with(monkeypatch, code):
    """A logged-in client whose every request fails with this status and a body that holds secrets."""

    def refuse(request, timeout):
        raise urllib.error.HTTPError(
            request.full_url, code, "Bad", {}, io.BytesIO(b'{"password":"hunter2","token":"tok-123"}')
        )

    monkeypatch.setattr(powerbi_ingest.urllib.request, "urlopen", refuse)
    client = powerbi_ingest.Client.__new__(powerbi_ingest.Client)
    client.url, client.token = "http://om", "tok-123"
    return client


def test_an_http_error_names_the_request_but_never_its_body_or_token(monkeypatch):
    """The message is method, path and status only."""
    client = client_failing_with(monkeypatch, 500)
    with pytest.raises(powerbi_ingest.OpenMetadataError) as caught:
        client.get("/api/v1/metrics")
    text = str(caught.value)
    assert "hunter2" not in text and "tok-123" not in text and "Bearer" not in text and "HTTP 500" in text


def test_only_a_real_404_status_is_absent(monkeypatch):
    """A path that merely contains 'HTTP 404' on a 403 must still raise."""
    assert client_failing_with(monkeypatch, 404).get_or_none("/api/v1/x") is None
    with pytest.raises(powerbi_ingest.OpenMetadataError):
        client_failing_with(monkeypatch, 403).get_or_none("/api/v1/x?q=HTTP 404")


def test_a_failed_ingestion_prints_only_the_exception_type(monkeypatch, capsys):
    """The connector's exception text can carry the client secret, so it is never printed."""

    class Workflow:
        """A workflow whose run fails with a message holding the secret."""

        @staticmethod
        def create(_config):
            """Build the workflow."""
            return Workflow()

        def execute(self):
            """Fail like a connector that echoes its configuration."""
            raise RuntimeError(f"bad config {SETTINGS['client_secret']}")

        def stop(self):
            """Nothing to release."""

    module = types.ModuleType("metadata.workflow.metadata")
    module.MetadataWorkflow = Workflow
    for name in ("metadata", "metadata.workflow"):
        monkeypatch.setitem(sys.modules, name, types.ModuleType(name))
    monkeypatch.setitem(sys.modules, "metadata.workflow.metadata", module)
    client = FakeServiceClient(None)
    assert powerbi_ingest.ingest(client, SETTINGS) == 1
    captured = capsys.readouterr()
    assert SETTINGS["client_secret"] not in captured.out + captured.err and "RuntimeError" in captured.err
