"""Tests for lineage/inventory_lineage.py (spec interface I5).

Fixtures (tests/fixtures/lineage/<engine>/) were produced from a v2.3-shaped copy of the inventory dbt project
(schemas bronze/silver/gold, polars aliases `*_polars`, CSV sources with `external.location`):
- polars: a real `dbt build` with dbt-core 1.12.8 + dbt-polars 0.6.2 against a local sqlite Iceberg catalog and
  the CSV fixtures; profiles.yml then names the REST Polaris catalog (lab placeholder host) the notebook uses.
- spark: a real `dbt compile` with dbt-core 1.12.8 + dbt-spark 1.11.1 (`method: session`, pyspark stubbed), with
  run_results reshaped to the `build` outcome Fabric Spark produced (models success, tests pass).
Both were minimized to the keys openlineage-dbt reads; paths, hostnames and ids are placeholders.

Tests marked `toolchain` need openlineage-dbt 1.56.0. They skip without it, unless INVENTORY_REQUIRE_TOOLCHAIN=1
(the Linux CI job), where a missing toolchain is a failure.
"""

import importlib.util
import json
import os
import shutil
from pathlib import Path

import pytest

from lineage import inventory_lineage as il

FIXTURES = Path(__file__).parent / "fixtures" / "lineage"
CATALOG_URI = "https://polaris-b1048abd.lab.test:8181/api/catalog"
WAREHOUSE = "inventory_v2"
RAW_NAMESPACE = "abfss://00000000-0000-0000-0000-00000000aaaa@onelake.dfs.fabric.microsoft.com"
RAW_ROOT = "00000000-0000-0000-0000-00000000bbbb/Files/staging"
RAW_FILES = [f"{RAW_ROOT}/inventory_stock_20260901_000000_00{i}.csv" for i in (1, 2)]
MODELS = [
    "br_inventory_stock",
    "audit_inventory_rejected",
    "sl_inventory",
    "gd_agg_inventory_site",
    "gd_fct_replenishment",
]
SCHEMAS = {
    "br_inventory_stock": "bronze",
    "audit_inventory_rejected": "silver",
    "sl_inventory": "silver",
    "gd_agg_inventory_site": "gold",
    "gd_fct_replenishment": "gold",
}
CREDENTIAL_ENV = "DBT_ENV_SECRET_POLARIS_CREDENTIAL"


# --- pure helpers (no openlineage needed) ---------------------------------------------------------------------


def test_job_namespace_is_per_engine():
    """Each engine gets its own job namespace, so the engines' jobs never merge."""
    assert il.job_namespace("spark") == "fabric-inventory-spark"
    assert il.job_namespace("polars") == "fabric-inventory-polars"
    with pytest.raises(ValueError):
        il.job_namespace("duckdb")


@pytest.mark.parametrize(
    "uri",
    [
        CATALOG_URI,
        "HTTPS://Polaris-B1048ABD.Lab.Test:8181/api/catalog/",
        "https://user:pw@polaris-b1048abd.lab.test:8181/api/catalog?x=1#frag",
    ],
)
def test_canonical_catalog_uri_normalizes(uri):
    """Case, trailing slash, userinfo, query and fragment do not change the catalog namespace."""
    assert il.canonical_catalog_uri(uri) == CATALOG_URI


@pytest.mark.parametrize(
    ("uri", "expected"),
    [
        ("https://h.test:443/api/catalog", "https://h.test/api/catalog"),
        ("http://h.test:80/api/catalog", "http://h.test/api/catalog"),
        ("https://[0:0:0:0:0:0:0:1]:8181/api/catalog", "https://[::1]:8181/api/catalog"),
    ],
)
def test_canonical_catalog_uri_ports_and_ipv6(uri, expected):
    """Default ports are dropped and IPv6 hosts are canonical."""
    assert il.canonical_catalog_uri(uri) == expected


@pytest.mark.parametrize(
    "uri", ["", "polaris:8181/api/catalog", "s3://bucket/x", "https://:8181/x", "https://h:99999/"]
)
def test_canonical_catalog_uri_rejects_without_echo(uri):
    """Invalid URIs raise without echoing the value (it could carry credentials)."""
    with pytest.raises(ValueError) as excinfo:
        il.canonical_catalog_uri(uri)
    if uri:
        assert uri not in str(excinfo.value)


def test_identities():
    """Iceberg and raw identities have the I5 shape and reject malformed parts."""
    assert il.iceberg_identity(CATALOG_URI + "/", WAREHOUSE, "gold", "gd_fct_replenishment_polars") == (
        CATALOG_URI,
        "inventory_v2.gold.gd_fct_replenishment_polars",
    )
    assert il.raw_identity(RAW_NAMESPACE + "/", RAW_ROOT + "/", "a.csv") == (RAW_NAMESPACE, f"{RAW_ROOT}/a.csv")
    with pytest.raises(ValueError):
        il.iceberg_identity(CATALOG_URI, "s3://warehouse", "gold", "t")
    with pytest.raises(ValueError):
        il.raw_identity(RAW_NAMESPACE, RAW_ROOT, "")


def test_secret_scan():
    """The scan finds raw and JSON-escaped secrets, ignores empty ones and never prints them."""
    tricky = 'pa"ss\\word'
    payload = json.dumps({"a": "token-123", "b": tricky})
    assert il.secret_hits(payload, ["absent", "token-123", None, "", tricky]) == [1, 4]
    assert il.secret_hits(payload.encode(), ["token-123"]) == [0]
    il.assert_no_secrets(payload, ["absent", None, ""])
    with pytest.raises(ValueError) as excinfo:
        il.assert_no_secrets(payload, ["absent", "token-123"], label="events")
    assert "token-123" not in str(excinfo.value)
    assert "positions [1]" in str(excinfo.value)


def test_enforce_column_lineage_drops_foreign_inputs():
    """A column-lineage facet naming a non-input dataset is dropped."""

    def field(name):
        return {"inputFields": [{"namespace": CATALOG_URI, "name": name, "field": "c"}]}

    event = {
        "inputs": [{"namespace": CATALOG_URI, "name": "inventory_v2.silver.sl_inventory"}],
        "outputs": [
            {"facets": {"columnLineage": {"fields": {"c": field("inventory_v2.silver.sl_inventory")}}}},
            {"facets": {"columnLineage": {"fields": {"c": field("silver.sl_inventory")}}}},
        ],
    }
    assert il._enforce_column_lineage(event) == 1  # pylint: disable=protected-access
    assert "columnLineage" in event["outputs"][0]["facets"]
    assert "columnLineage" not in event["outputs"][1]["facets"]


# --- full path (openlineage-dbt) ------------------------------------------------------------------------------


@pytest.fixture(name="toolchain", scope="module")
def _toolchain():
    if importlib.util.find_spec("openlineage") is None or (
        importlib.util.find_spec("openlineage.common.provider.dbt.local") is None
    ):
        if os.environ.get("INVENTORY_REQUIRE_TOOLCHAIN") == "1":
            pytest.fail("openlineage-dbt is required (INVENTORY_REQUIRE_TOOLCHAIN=1) but not installed")
        pytest.skip("openlineage-dbt not installed")


def _real_sql_parser() -> bool:
    try:
        import openlineage_sql  # pylint: disable=import-outside-toplevel,import-error
    except ImportError:
        return False
    return callable(getattr(openlineage_sql, "parse", None))


def _events(engine, root=FIXTURES, **overrides):
    kwargs = {
        "engine": engine,
        "catalog_uri": CATALOG_URI,
        "warehouse": WAREHOUSE,
        "raw_namespace": RAW_NAMESPACE,
        "raw_root": RAW_ROOT,
        "profiles_dir": str(root / engine),
        "target": "fabric",
    }
    kwargs.update(overrides)
    return il.openlineage_events(str(root), str(root / kwargs["engine"]), **kwargs)


@pytest.fixture(name="events", scope="module")
def _all_events(toolchain):  # pylint: disable=unused-argument
    saved = os.environ.pop(CREDENTIAL_ENV, None)  # the credential is never read, so it need not be set
    try:
        return {engine: _events(engine) for engine in il.ENGINES}
    finally:
        if saved is not None:
            os.environ[CREDENTIAL_ENV] = saved


def _identities(datasets):
    return [(d["namespace"], d["name"]) for d in datasets]


def _model_events(events):
    """unique_id -> COMPLETE event of each model run."""
    return {
        e["job"]["facets"]["dbt_node"]["unique_id"]: e
        for e in events
        if e["eventType"] == "COMPLETE" and e["job"]["name"].endswith(".build.run")
    }


def _table(engine, model):
    alias = model + ("_polars" if engine == "polars" else "")
    return (CATALOG_URI, f"{WAREHOUSE}.{SCHEMAS[model]}.{alias}")


@pytest.mark.toolchain
@pytest.mark.parametrize("engine", il.ENGINES)
def test_events_are_json_and_job_namespace_per_engine(events, engine):
    """Events are JSON-ready and carry the engine's job namespace."""
    assert events[engine]
    assert json.loads(il.events_json(events[engine])) == events[engine]
    assert {e["job"]["namespace"] for e in events[engine]} == {f"fabric-inventory-{engine}"}
    assert {e["eventType"] for e in events[engine]} == {"START", "COMPLETE"}


@pytest.mark.toolchain
@pytest.mark.parametrize("engine", il.ENGINES)
def test_model_identities(events, engine):
    """Model outputs are Polaris tables and the bronze inputs are the raw OneLake files."""
    runs = _model_events(events[engine])
    assert sorted(runs) == sorted(f"model.inventory.{m}" for m in MODELS)
    for model in MODELS:
        assert _identities(runs[f"model.inventory.{model}"]["outputs"]) == [_table(engine, model)]
    assert _identities(runs["model.inventory.br_inventory_stock"]["inputs"]) == [(RAW_NAMESPACE, f) for f in RAW_FILES]
    namespaces = {d["namespace"] for e in events[engine] for d in e["inputs"] + e["outputs"]}
    assert namespaces == {CATALOG_URI, RAW_NAMESPACE}


@pytest.mark.toolchain
@pytest.mark.parametrize("engine", il.ENGINES)
def test_outputs_equal_downstream_ref_inputs(events, engine):
    """Every model output identity is the input identity its ref consumers use."""
    manifest = json.loads((FIXTURES / engine / "manifest.json").read_text(encoding="utf-8"))
    runs = _model_events(events[engine])
    output_of = {uid: _identities(e["outputs"])[0] for uid, e in runs.items()}
    checked = 0
    for uid, event in runs.items():
        parents = [p for p in manifest["nodes"][uid]["depends_on"]["nodes"] if p.startswith("model.")]
        inputs = _identities(event["inputs"])
        for parent in parents:
            assert output_of[parent] in inputs
            checked += 1
        assert len(inputs) == len(parents) or uid.endswith("br_inventory_stock")
    assert checked == 4


@pytest.mark.toolchain
def test_engines_merge_only_at_raw_files(events):
    """The two engines' graphs share exactly the raw files."""

    def datasets(engine):
        return {(d["namespace"], d["name"]) for e in events[engine] for d in e["inputs"] + e["outputs"]}

    assert datasets("spark") & datasets("polars") == {(RAW_NAMESPACE, f) for f in RAW_FILES}


@pytest.mark.toolchain
def test_catalog_namespace_matches_upstream_polars(toolchain):  # pylint: disable=unused-argument
    """Our Iceberg identity equals openlineage-dbt's own polars REST identity."""
    from openlineage.common.provider.dbt.polars import parse_polars_profile  # pylint: disable=import-outside-toplevel,import-error

    for uri in [
        CATALOG_URI,
        "HTTPS://Polaris-B1048ABD.Lab.Test:8181/api/catalog/",
        "https://u:p@h.test:443/api/catalog?q=1",
        "http://10.0.0.5:80/api/catalog",
    ]:
        profile = {
            "type": "polars",
            "database": "inventory",
            "catalogs": [
                {"name": "inventory", "type": "iceberg", "pyiceberg_type": "rest", "uri": uri, "warehouse": WAREHOUSE}
            ],
        }
        catalogs = parse_polars_profile(profile)
        upstream = catalogs.dataset_identity("inventory", "gold", "gd_fct_replenishment_polars")
        assert upstream == il.iceberg_identity(uri, WAREHOUSE, "gold", "gd_fct_replenishment_polars")


@pytest.mark.toolchain
@pytest.mark.parametrize("engine", il.ENGINES)
def test_column_lineage_names_only_event_inputs(events, engine):
    """Column-lineage origins are event inputs (Spark origins bypass node identity)."""
    facets = 0
    for event in events[engine]:
        inputs = set(_identities(event["inputs"]))
        for output in event["outputs"]:
            facet = output.get("facets", {}).get("columnLineage")
            if not facet:
                continue
            facets += 1
            for field in facet["fields"].values():
                assert field["inputFields"]
                assert set(_identities(field["inputFields"])) <= inputs
    if _real_sql_parser():
        assert facets >= 3  # sl_inventory, gd_agg_inventory_site and gd_fct_replenishment
    elif os.environ.get("INVENTORY_REQUIRE_TOOLCHAIN") == "1":
        pytest.fail("openlineage-sql is required for column lineage but its parser is unavailable")


def _copy_fixtures(tmp_path):
    root = tmp_path / "project"
    shutil.copytree(FIXTURES, root)
    return root


@pytest.mark.toolchain
@pytest.mark.parametrize("engine", il.ENGINES)
def test_no_secrets_in_events(toolchain, tmp_path, monkeypatch, engine):  # pylint: disable=unused-argument
    """Secrets in the env, the profile and run_results messages never reach the events."""
    secrets = ["synthetic-env-credential-7f3a", "synthetic-profile-secret-91c2", "synthetic-message-secret-4d8e"]
    root = _copy_fixtures(tmp_path)
    monkeypatch.setenv(CREDENTIAL_ENV, secrets[0])
    profile = root / engine / "profiles.yml"
    text = profile.read_text(encoding="utf-8")
    profile.write_text(
        text.rstrip("\n")
        + f"\n      client_secret: {secrets[1]}\n      token: \"{{{{ env_var('{CREDENTIAL_ENV}') }}}}\"\n",
        encoding="utf-8",
    )
    run_results_path = root / engine / "run_results.json"
    run_results = json.loads(run_results_path.read_text(encoding="utf-8"))
    for result in run_results["results"]:
        result["message"] = f"Error: login failed with secret {secrets[2]}"
    run_results_path.write_text(json.dumps(run_results), encoding="utf-8")
    assert il.secret_hits(run_results_path.read_text(encoding="utf-8"), secrets) == [2]  # the scan is not vacuous

    payload = il.events_json(_events(engine, root=root))
    assert not il.secret_hits(payload, secrets)
    il.assert_no_secrets(payload, secrets)


@pytest.mark.toolchain
@pytest.mark.parametrize("engine", il.ENGINES)
def test_external_query_source_is_the_catalog(toolchain, tmp_path, engine):  # pylint: disable=unused-argument
    """If an adapter reports a query id, the externalQuery facet names the Polaris catalog (dataset_namespace)."""
    root = _copy_fixtures(tmp_path)
    run_results_path = root / engine / "run_results.json"
    run_results = json.loads(run_results_path.read_text(encoding="utf-8"))
    for result in run_results["results"]:
        result["adapter_response"] = {"query_id": "q-1"}
    run_results_path.write_text(json.dumps(run_results), encoding="utf-8")
    facets = [e["run"]["facets"]["externalQuery"] for e in _model_events(_events(engine, root=root)).values()]
    assert len(facets) == len(MODELS)
    assert {(f["externalQueryId"], f["source"]) for f in facets} == {("q-1", CATALOG_URI)}


@pytest.mark.toolchain
def test_profile_must_match_engine(toolchain, tmp_path):  # pylint: disable=unused-argument
    """A profile of the other engine or a missing target is rejected."""
    root = _copy_fixtures(tmp_path)
    with pytest.raises(ValueError, match="does not match engine"):
        _events("polars", root=root, profiles_dir=str(root / "spark"))
    with pytest.raises(ValueError, match="no output"):
        _events("spark", root=root, target="missing")


@pytest.mark.toolchain
@pytest.mark.parametrize(
    "overrides", [{"warehouse": "other_catalog"}, {"catalog_uri": "https://other.lab.test:8181/api/catalog"}]
)
def test_polars_catalog_must_be_the_polaris_catalog(toolchain, overrides):  # pylint: disable=unused-argument
    """A polars run against another catalog than catalog_uri/warehouse is rejected."""
    with pytest.raises(ValueError, match="not the Polaris catalog"):
        _events("polars", **overrides)
