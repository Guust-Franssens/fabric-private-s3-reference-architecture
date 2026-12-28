"""Real notebook cells + real local PyIceberg; SQLite/CSV/SqlCatalog adapters are NOT Spark, Polaris or S3 evidence."""

# Independent physical-schema assertions intentionally repeat public contract fields.
# pylint: disable=duplicate-code

from collections import Counter
from datetime import date, datetime
import json
from uuid import uuid4

import pyarrow as pa
from pyiceberg.exceptions import CommitFailedException, TableAlreadyExistsError
import pytest

from . import support
from .support import RECORDING, Frame, execute, run_setup


def _pristine(exports: dict[str, list[dict]]) -> None:
    for rows in exports.values():
        rows.pop()  # Remove only the deliberately appended duplicate or malformed row.


def _physical_tables(namespace: dict) -> dict:
    return {name: namespace["local_catalog"].load_table(tuple(name.split("/"))) for name in namespace["STAGES"]}


def _rows(table) -> pa.Table:
    return table.scan().to_arrow()


def test_fixed_outcome_and_real_retention(make_run) -> None:  # pylint: disable=too-many-locals,too-many-statements
    """Independent expected counts/rule plus two real Iceberg commits per table and unchanged source bytes."""
    namespace = make_run()
    source_before = {path.name: path.read_bytes() for path in namespace["raw_folder"].iterdir()}
    execute(namespace, *RECORDING)
    receipt = namespace["receipt"]
    assert receipt["counts"] == {
        "raw": 146,
        "duplicate": 1,
        "rejected": 1,
        "silver": 144,
        "site_summary": 6,
        "proposals": 7,
    }
    assert json.loads(namespace["exits"][0]) == receipt and len(namespace["exits"]) == 1
    assert receipt["platform_job_id"] is None and receipt["execution_id"] == namespace["EXECUTION_ID"]
    assert receipt["run_uri"] == "s3://inventory-test-store"
    assert receipt["catalog"] == {
        "uri": "https://polaris.local.test:8181/api/catalog",
        "warehouse": "inventory_v2",
        "iceberg_root": namespace["local_iceberg_root"],
    }
    assert receipt["catalog_tables_before"] == 0
    assert receipt["catalog_tables_after"] == sorted(name.replace("/", ".") for name in namespace["STAGES"])
    assert receipt["source_uri"] == (
        f"abfss://{namespace['WORKSPACE_ID']}@onelake.dfs.fabric.microsoft.com/"
        f"{namespace['LAKEHOUSE_ID']}/Files/staging"
    )
    assert receipt["verified_final_output"]["proposed_units"] == 373
    assert receipt["verified_final_output"]["identifier"] == "gold.gd_fct_replenishment"
    assert len(receipt["source_files"]) == 2 and [file["rows"] for file in receipt["source_files"]] == [73, 73]
    assert {file["uri"] for file in receipt["source_files"]} == {
        f"{receipt['source_uri']}/inventory_stock_20260901_000000_{index:03d}.csv" for index in (1, 2)
    }
    actual = _physical_tables(namespace)
    bronze = _rows(actual["bronze/br_inventory_stock"])
    raw_names = namespace["RAW_SCHEMA"].names
    assert Counter(tuple(row[name] for name in raw_names) for row in bronze.to_pylist()) == Counter(
        tuple(row[name] for name in raw_names) for row in namespace["raw_data"].to_pylist()
    )
    assert all(
        row["_source_system"] == "inventory" and row["_execution_id"] == receipt["execution_id"]
        for row in bronze.to_pylist()
    )
    rejected = _rows(actual["silver/audit_inventory_rejected"]).to_pylist()
    assert len(rejected) == 1 and rejected[0]["on_hand_units"] == "not-a-quantity"
    assert rejected[0]["rejection_reason"] == "invalid_quantity"
    proposals = _rows(actual["gold/gd_fct_replenishment"]).to_pylist()
    assert sum(row["suggested_units"] for row in proposals) == 373
    hand_check = next(row for row in proposals if (row["site_id"], row["product_id"]) == (1, 1))
    assert (
        hand_check["on_hand_units"],
        hand_check["reorder_point_units"],
        hand_check["target_stock_units"],
        hand_check["suggested_units"],
    ) == (10, 20, 50, 40)
    assert source_before == {path.name: path.read_bytes() for path in namespace["raw_folder"].iterdir()}
    root = namespace["local_iceberg_root"]
    assert namespace["iceberg_catalog"].catalog is not namespace["verification_catalog"].catalog
    for name, table in actual.items():
        facts = receipt["stages"][name]
        snapshot = table.current_snapshot()
        initial = table.metadata.snapshots[0]
        parent = namespace["STAGES"][name][2]
        assert len(table.metadata.snapshots) == 2 and table.metadata.format_version == 2
        assert initial.snapshot_id == facts["initial_commit"]["snapshot"]["snapshot_id"]
        assert initial.parent_snapshot_id is None and initial.sequence_number == 1
        assert snapshot.snapshot_id == facts["snapshot_id"] and snapshot.parent_snapshot_id == initial.snapshot_id
        assert snapshot.sequence_number == facts["sequence_number"] == 2
        assert table.properties["commit.retry.num-retries"] == "0"
        assert _rows(table).schema.equals(namespace["STAGES"][name][0])
        assert table.location() == facts["uri"] == f"{root}/{name}"
        assert table.metadata_location == facts["metadata_location"]
        summary = snapshot.summary.additional_properties
        initial_summary = initial.summary.additional_properties
        assert summary["parent_uri"] == (f"{root}/{parent}" if parent else receipt["source_uri"])
        assert summary["parent_stage_snapshot_id"] == (str(receipt["stages"][parent]["snapshot_id"]) if parent else "")
        assert summary["table_identifier"] == facts["identifier"] == name.replace("/", ".")
        assert receipt["execution_id"] not in facts["uri"]
        initial_commit = facts["initial_commit"]
        commit = facts["commit"]
        assert all(initial_summary[key] == value for key, value in initial_commit["metadata"].items())
        assert initial_summary["total-records"] == "0"
        assert initial.timestamp_ms == initial_commit["snapshot"]["timestamp"]
        assert all(summary[key] == value for key, value in commit["metadata"].items())
        assert snapshot.timestamp_ms == commit["snapshot"]["timestamp"]
        assert commit["snapshot"]["operation"] == "append"
        assert (
            int(datetime.fromisoformat(commit["metadata"]["write_started_at"]).timestamp() * 1000)
            <= snapshot.timestamp_ms
        )
        assert snapshot.timestamp_ms <= int(datetime.fromisoformat(facts["write_completed_at"]).timestamp() * 1000)
    writes = [identifier for action, identifier in namespace["calls"] if action == "write"]
    assert sorted(writes) == sorted(facts["identifier"] for facts in receipt["stages"].values())


@pytest.mark.parametrize("suffix", ["?transport_context=example", "#fragment", "?transport_context=example#fragment"])
def test_transport_metadata_does_not_enter_provenance(make_run, suffix: str) -> None:
    """Fabric transport tails must not change logical provenance or be persisted in Iceberg layers."""
    namespace = make_run()
    collect = namespace["bounded_rows"]

    def transport_rows(frame: Frame, maximum: int) -> list[dict]:
        rows = collect(frame, maximum)
        if frame.columns == namespace["RAW_SCHEMA"].names:
            return [row | {"_source_file": row["_source_file"] + suffix} for row in rows]
        return rows

    namespace["bounded_rows"] = transport_rows
    execute(namespace, *RECORDING)
    expected_sources = {item["uri"] for item in namespace["source_files"]}
    physical = _physical_tables(namespace)
    for name in ("bronze/br_inventory_stock", "silver/audit_inventory_rejected"):
        sources = _rows(physical[name]).column("_source_file").to_pylist()
        assert sources and set(sources) <= expected_sources
        assert all("?" not in source and "#" not in source for source in sources)
    assert namespace["receipt"]["counts"]["raw"] == 146
    assert namespace["receipt"]["verified_final_output"]["proposed_units"] == 373
    assert "transport_context" not in json.dumps(namespace["receipt"])


@pytest.mark.parametrize("damage", ["different_file", "different_value", "missing_metadata"])
def test_transport_normalization_preserves_raw_integrity_checks(make_run, damage: str) -> None:
    """Removing transport tails must not hide a different source, changed value, or missing provenance."""
    namespace = make_run()
    collect = namespace["bounded_rows"]

    def changed_rows(frame: Frame, maximum: int) -> list[dict]:
        rows = collect(frame, maximum)
        if frame.columns == namespace["RAW_SCHEMA"].names:
            rows = [row | {"_source_file": row["_source_file"] + "?transport_context=example"} for row in rows]
            if damage == "different_file":
                rows[0]["_source_file"] = rows[0]["_source_file"].replace("_001.csv", "_999.csv")
            elif damage == "different_value":
                rows[0]["on_hand_units"] = "9999"
            else:
                rows[0]["_source_file"] = None
        return rows

    namespace["bounded_rows"] = changed_rows
    with pytest.raises(ValueError):
        execute(namespace, "raw")
    assert not namespace["exits"] and not namespace["stage_tables"]
    assert not any(action == "write" for action, _ in namespace["calls"])


def test_threshold_equality_is_healthy(make_run) -> None:
    """Strict <, not <=: the actual SQL writes typed empty proposals and typed empty rejects."""

    def healthy(exports: dict[str, list[dict]]) -> None:
        _pristine(exports)
        for rows in exports.values():
            for row in rows:
                row["on_hand_units"] = str(
                    int(row["daily_demand_units"]) * int(row["lead_time_days"]) + int(row["safety_stock_units"])
                )

    namespace = make_run(healthy)
    execute(namespace, *RECORDING)
    assert namespace["receipt"]["counts"]["proposals"] == 0
    assert namespace["receipt"]["counts"]["silver"] == 144
    assert namespace["receipt"]["counts"]["rejected"] == namespace["receipt"]["counts"]["duplicate"] == 0
    assert namespace["final_proposals"].num_rows == 0
    assert namespace["final_proposals"].schema.equals(namespace["PROPOSAL_SCHEMA"])
    assert namespace["stage_tables"]["silver/audit_inventory_rejected"].schema.equals(namespace["REJECT_SCHEMA"])
    assert namespace["receipt"]["verified_final_output"]["proposed_units"] == 0


def test_suggestions_are_nonnegative(make_run) -> None:
    """A genuinely below-threshold pair can have a target below stock, but never negative suggested units."""

    def lower_target(exports: dict[str, list[dict]]) -> None:
        for rows in exports.values():
            for row in rows:
                if (row["site_id"], row["product_id"]) == ("1", "1"):
                    row["target_stock_units"] = "5"

    namespace = make_run(lower_target)
    execute(namespace, *RECORDING)
    hand_check = next(
        row for row in namespace["final_proposals"].to_pylist() if (row["site_id"], row["product_id"]) == (1, 1)
    )
    assert hand_check["suggested_units"] == 0


def test_missing_pairs_block_gold(make_run) -> None:
    """A 143-pair input must fail, even though it is bounded, unique and could yield plausible proposals."""

    def missing(exports: dict[str, list[dict]]) -> None:
        for name, rows in exports.items():
            exports[name] = [row for row in rows if (row["site_id"], row["product_id"]) != ("6", "23")]

    namespace = make_run(missing)
    with pytest.raises(ValueError, match="complete 144-pair"):
        execute(namespace, *RECORDING)
    assert not namespace["exits"] and "receipt" not in namespace
    assert (namespace["local_output"] / "iceberg" / "bronze" / "br_inventory_stock" / "metadata").exists()
    assert not (namespace["local_output"] / "iceberg" / "gold").exists()
    assert namespace["local_catalog"].list_tables("silver") == [("silver", "audit_inventory_rejected")]


@pytest.mark.parametrize(
    ("problem", "message"),
    [
        ("conflict", "Conflicting duplicates"),
        ("unknown", "Invalid keys"),
        ("malformed_key", "Invalid keys"),
        ("snapshot", "snapshot"),
        ("label", "Contradictory"),
        ("rejected_label", "Contradictory"),
        ("sku_alias", "Contradictory"),
        ("blank_label", "missing labels"),
    ],
)
def test_invalid_domain_and_labels_block_gold(make_run, problem: str, message: str) -> None:
    """No arbitrary winner, dropped unknown key or contradictory lookup text can produce success."""

    def change(exports: dict[str, list[dict]]) -> None:
        first, last = list(exports.values())
        if problem == "conflict":
            first.append(dict(first[0], on_hand_units="11"))
        elif problem == "unknown":
            last.append(dict(last[0], site_id="999"))
        elif problem == "malformed_key":
            last[0]["product_id"] = "1.5"
        elif problem == "snapshot":
            last[0]["snapshot_date"] = "2026-08-31"
        elif problem == "label":
            first[1]["region_name"] = "Contradiction"
        elif problem == "rejected_label":
            last[-1]["site_name"] = "Contradiction"
        elif problem == "sku_alias":
            for rows in exports.values():
                for row in rows:
                    if row["product_id"] == "2":
                        row["sku_code"] = "SYN-001"
        else:
            first[1]["unit_name"] = " "

    namespace = make_run(change)
    with pytest.raises(ValueError, match=message):
        execute(namespace, *RECORDING)
    assert not namespace["exits"] and not (namespace["local_output"] / "iceberg" / "gold").exists()


def test_normalized_equivalence_not_arbitrary_dedup(make_run) -> None:
    """Surrounding spaces and numeric leading zeros normalize, while Bronze retains the raw differences."""

    def spaces(exports: dict[str, list[dict]]) -> None:
        first = next(iter(exports.values()))
        first[0]["site_name"] = "  Alder Hub  "
        first[0]["on_hand_units"] = "0010"

    namespace = make_run(spaces)
    execute(namespace, *RECORDING)
    assert namespace["receipt"]["counts"]["duplicate"] == 1
    assert namespace["receipt"]["counts"]["silver"] == 144
    assert any(
        row["site_name"] == "  Alder Hub  "
        for row in namespace["stage_tables"]["bronze/br_inventory_stock"].to_pylist()
    )
    assert all(
        row["site_name"] == row["site_name"].strip()
        for row in namespace["stage_tables"]["silver/sl_inventory"].to_pylist()
    )


@pytest.mark.parametrize("layer", ["bronze", "silver"])
def test_previous_layers_are_actual_readbacks(make_run, layer: str) -> None:
    """Change only the old source after verified persistence; the actual next SQL must still see stock 10."""
    namespace = make_run()
    persist_stage = namespace["persist_stage"]
    source_name = "bronze_input" if layer == "bronze" else "silver_candidate"
    stage = "bronze/br_inventory_stock" if layer == "bronze" else "silver/sl_inventory"

    def stale_source(name: str, frame) -> tuple:
        result = persist_stage(name, frame)  # Keep all real write/readback checks before changing the old source.
        if name == stage:
            source = namespace[source_name]
            rows = source.to_pylist() if layer == "bronze" else [row.asDict() for row in source.collect()]
            for row in rows:
                if (int(row["site_id"]), int(row["product_id"])) == (1, 1):
                    row["on_hand_units"] = "11" if layer == "bronze" else 11
            stale = pa.Table.from_pylist(rows, schema=namespace["STAGES"][stage][0])
            namespace[source_name] = stale if layer == "bronze" else namespace["spark_frame"](stale)
        return result

    namespace["persist_stage"] = stale_source
    execute(namespace, "raw", "bronze", "silver")
    if layer == "silver":
        execute(namespace, "gold")
    source = namespace[source_name]
    old_rows = source.to_pylist() if layer == "bronze" else [row.asDict() for row in source.collect()]
    persisted = namespace["read_stage"](stage)[0]
    for rows, expected_stock in ((old_rows, 11), (persisted.to_pylist(), 10)):
        assert {
            int(row["on_hand_units"]) for row in rows if (int(row["site_id"]), int(row["product_id"])) == (1, 1)
        } == {expected_stock}
    downstream = "silver/sl_inventory" if layer == "bronze" else "gold/gd_fct_replenishment"
    actual = next(
        row
        for row in namespace["stage_tables"][downstream].to_pylist()
        if (row["site_id"], row["product_id"]) == (1, 1)
    )
    assert actual["on_hand_units"] == 10, "Next-stage SQL consumed the old in-memory source instead of persisted rows."
    if layer == "silver":
        assert actual["suggested_units"] == 40


@pytest.mark.parametrize(
    "fault",
    [
        "swapped_sites",
        "unknown_site",
        "duplicate_site",
        "site_name",
        "region_name",
        "snapshot_date_id",
        "snapshot_date",
        "inventory_pairs",
        "on_hand_units",
        "at_risk_pairs",
        "proposed_units",
    ],
)
def test_site_reconciliation_rejects_globally_balanced_errors(make_run, fault: str) -> None:
    """Persist faulty site results through all real checks; unchanged grand totals cannot authorize a receipt."""

    def uniform_healthy_stock(exports: dict[str, list[dict]]) -> None:
        _pristine(exports)
        for rows in exports.values():
            for row in rows:
                row["on_hand_units"] = "1000000000"

    namespace = make_run(uniform_healthy_stock if fault == "duplicate_site" else None)
    persist_stage = namespace["persist_stage"]
    metrics = ("inventory_pairs", "on_hand_units", "at_risk_pairs", "proposed_units")

    def altered_summary(name: str, frame) -> tuple:
        if name == "gold/gd_agg_inventory_site":
            rows = [row.asDict() for row in frame.collect()]
            before = {metric: sum(row[metric] for row in rows) for metric in metrics}
            if fault in metrics:
                donor = next(row for row in rows if row[fault] > 0)
                receiver = next(row for row in rows if row["site_id"] != donor["site_id"])
                donor[fault] -= 1
                receiver[fault] += 1
            elif fault == "swapped_sites":
                for row in rows:
                    row["site_id"] = 7 - row["site_id"]
            elif fault == "unknown_site":
                rows[0]["site_id"] = 7
            elif fault == "duplicate_site":
                rows[0] = dict(rows[1])
            else:
                rows[0][fault] = {
                    "site_name": "Wrong Hub",
                    "region_name": "Wrong Region",
                    "snapshot_date_id": 20260831,
                    "snapshot_date": date(2026, 8, 31),
                }[fault]
            assert before == {metric: sum(row[metric] for row in rows) for metric in metrics}
            frame = Frame(rows, frame.columns, frame.engine)
        return persist_stage(name, frame)

    namespace["persist_stage"] = altered_summary
    execute(namespace, "raw", "bronze", "silver", "gold")
    assert len([call for call in namespace["calls"] if call[0] == "write"]) == 5
    with pytest.raises(ValueError, match="Persisted Gold site"):
        execute(namespace, "verify")
    assert not namespace["exits"] and "receipt" not in namespace


@pytest.mark.parametrize("fault", ["count", "units"])
def test_site_reconciliation_checks_detailed_proposals(make_run, fault: str) -> None:
    """Moving a zero-unit proposal or redistributing units leaves all grand totals unchanged."""

    def zero_units(exports: dict[str, list[dict]]) -> None:
        for rows in exports.values():
            for row in rows:
                if (row["site_id"], row["product_id"]) == ("1", "1"):
                    row["target_stock_units"] = "5"

    namespace = make_run(zero_units)
    persist_stage = namespace["persist_stage"]

    def altered_proposals(name: str, frame) -> tuple:
        if name == "gold/gd_fct_replenishment":
            rows = [row.asDict() for row in frame.collect()]
            before = sum(row["suggested_units"] for row in rows)
            if fault == "count":
                moved = next(row for row in rows if (row["site_id"], row["product_id"]) == (1, 1))
                assert moved["suggested_units"] == 0
                moved["site_id"] = 2
            else:
                donor = next(row for row in rows if row["suggested_units"] > 0)
                receiver = next(row for row in rows if row["site_id"] != donor["site_id"])
                donor["suggested_units"] -= 1
                receiver["suggested_units"] += 1
            assert len(rows) == 7 and before == sum(row["suggested_units"] for row in rows)
            frame = Frame(rows, frame.columns, frame.engine)
        return persist_stage(name, frame)

    namespace["persist_stage"] = altered_proposals
    execute(namespace, "raw", "bronze", "silver", "gold")
    with pytest.raises(ValueError, match="Persisted Gold site"):
        execute(namespace, "verify")
    assert not namespace["exits"] and "receipt" not in namespace


def test_detail_reconciliation_rejects_wrong_product(make_run) -> None:
    """A wrong product at the correct site leaves every site and global total unchanged."""
    namespace = make_run()
    persist_stage = namespace["persist_stage"]

    def altered_proposals(name: str, frame) -> tuple:
        if name == "gold/gd_fct_replenishment":
            rows = [row.asDict() for row in frame.collect()]
            row = next(row for row in rows if (row["site_id"], row["product_id"]) == (2, 4))
            row["product_id"] = 5
            frame = Frame(rows, frame.columns, frame.engine)
        return persist_stage(name, frame)

    namespace["persist_stage"] = altered_proposals
    execute(namespace, "raw", "bronze", "silver", "gold")
    with pytest.raises(ValueError, match="Persisted Gold detailed proposals"):
        execute(namespace, "verify")
    assert not namespace["exits"] and "receipt" not in namespace


@pytest.mark.parametrize(
    "fault",
    [
        "snapshot_date",
        "snapshot_date_id",
        "on_hand_units",
        "reorder_point_units",
        "target_stock_units",
        "units",
        "duplicate",
    ],
)
def test_detail_reconciliation_rejects_balanced_faults(make_run, fault: str) -> None:
    """Keep per-site counts and totals unchanged while corrupting individual business records."""
    namespace = make_run()
    persist_stage = namespace["persist_stage"]

    def altered_proposals(name: str, frame) -> tuple:
        if name == "gold/gd_fct_replenishment":
            rows = [row.asDict() for row in frame.collect()]
            first = next(row for row in rows if (row["site_id"], row["product_id"]) == (1, 1))
            second = next(row for row in rows if (row["site_id"], row["product_id"]) == (1, 9))
            if fault == "snapshot_date":
                first[fault] = date(2026, 8, 31)
            elif fault == "units":
                assert first["suggested_units"] > 0
                first["suggested_units"] -= 1
                second["suggested_units"] += 1
            elif fault == "duplicate":
                second["product_id"] = first["product_id"]
            else:
                first[fault] += 1
            frame = Frame(rows, frame.columns, frame.engine)
        return persist_stage(name, frame)

    namespace["persist_stage"] = altered_proposals
    execute(namespace, "raw", "bronze", "silver", "gold")
    with pytest.raises(ValueError, match="Persisted Gold detailed proposals"):
        execute(namespace, "verify")
    assert not namespace["exits"] and "receipt" not in namespace


@pytest.mark.parametrize("fault", ["missing", "extra"])
def test_detail_reconciliation_rejects_missing_or_extra(make_run, fault: str) -> None:
    """Neither dropping nor adding a proposal may result in a successful receipt."""
    namespace = make_run()
    persist_stage = namespace["persist_stage"]

    def altered_proposals(name: str, frame) -> tuple:
        if name == "gold/gd_fct_replenishment":
            rows = [row.asDict() for row in frame.collect()]
            if fault == "missing":
                rows.pop()
            else:
                rows.append(dict(rows[0]))
            frame = Frame(rows, frame.columns, frame.engine)
        return persist_stage(name, frame)

    namespace["persist_stage"] = altered_proposals
    execute(namespace, "raw", "bronze", "silver", "gold")
    with pytest.raises(ValueError, match="Persisted Gold"):
        execute(namespace, "verify")
    assert not namespace["exits"] and "receipt" not in namespace


def test_detail_reconciliation_catches_sql_error(make_run, monkeypatch) -> None:
    """The independent check catches faulty Gold SQL, not just corrupted persistence."""
    namespace = make_run()
    original_cells = support.cells

    def changed_cells() -> dict[str, str]:
        source = original_cells()
        before = "SELECT snapshot_date_id, snapshot_date, site_id, product_id, on_hand_units,"
        after = (
            "SELECT snapshot_date_id, snapshot_date, site_id, "
            "CASE WHEN site_id = 2 AND product_id = 4 THEN 5 ELSE product_id END AS product_id, on_hand_units,"
        )
        assert source["gold"].count(before) == 1
        source["gold"] = source["gold"].replace(before, after)
        return source

    monkeypatch.setattr(support, "cells", changed_cells)
    execute(namespace, "raw", "bronze", "silver", "gold")
    with pytest.raises(ValueError, match="Persisted Gold detailed proposals"):
        execute(namespace, "verify")
    assert not namespace["exits"] and "receipt" not in namespace


def test_detail_reconciliation_checks_zero_unit_proposal(make_run) -> None:
    """Zero units do not make a wrong product identity a legitimate proposal."""

    def zero_units(exports: dict[str, list[dict]]) -> None:
        for rows in exports.values():
            for row in rows:
                if (row["site_id"], row["product_id"]) == ("1", "1"):
                    row["target_stock_units"] = "5"

    namespace = make_run(zero_units)
    persist_stage = namespace["persist_stage"]

    def altered_proposals(name: str, frame) -> tuple:
        if name == "gold/gd_fct_replenishment":
            rows = [row.asDict() for row in frame.collect()]
            row = next(row for row in rows if (row["site_id"], row["product_id"]) == (1, 1))
            assert row["suggested_units"] == 0
            row["product_id"] = 2
            frame = Frame(rows, frame.columns, frame.engine)
        return persist_stage(name, frame)

    namespace["persist_stage"] = altered_proposals
    execute(namespace, "raw", "bronze", "silver", "gold")
    with pytest.raises(ValueError, match="Persisted Gold detailed proposals"):
        execute(namespace, "verify")
    assert not namespace["exits"] and "receipt" not in namespace


@pytest.mark.parametrize("fault", ["row", "schema", "snapshots", "parent", "metadata", "location", "retries"])
def test_readback_mismatch_blocks_next_layer(make_run, fault: str) -> None:
    """Actual helper validation sees altered rows/schema/snapshots/metadata/location before Silver processing."""
    namespace = make_run()
    read_stage = namespace["read_stage"]

    def mismatch(name: str, catalog=None) -> tuple:
        actual, facts = read_stage(name, catalog)
        if fault == "row":
            actual = actual.slice(0, actual.num_rows - 1)
        elif fault == "schema":
            actual = actual.rename_columns(["wrong_name"] + actual.column_names[1:])
        elif fault == "snapshots":
            facts = facts | {"snapshot_count": 2}
        elif fault == "parent":
            facts = facts | {"parent_snapshot_id": 1}
        elif fault == "metadata":
            facts = facts | {"summary": facts["summary"] | {"execution_id": "wrong"}}
        elif fault == "location":
            facts = facts | {"location": facts["location"] + "-other"}
        else:
            facts = facts | {"properties": {}}
        return actual, facts

    namespace["read_stage"] = mismatch
    with pytest.raises(ValueError, match="Persisted|immutable"):
        execute(namespace, *RECORDING)
    assert not namespace["exits"] and not (namespace["local_output"] / "iceberg" / "silver").exists()


def test_final_reread_detects_change(make_run) -> None:
    """Final verification is a fresh read, not a JSON summary of earlier cached success."""
    namespace = make_run()
    execute(namespace, "raw", "bronze", "silver", "gold")
    read_stage = namespace["read_stage"]

    def altered(name: str, catalog=None) -> tuple:
        table, facts = read_stage(name, catalog)
        if name == "gold/gd_fct_replenishment":
            table = table.slice(0, 1)
        return table, facts

    namespace["read_stage"] = altered
    with pytest.raises(ValueError, match="typed rows/count"):
        execute(namespace, "verify")
    assert not namespace["exits"]


@pytest.mark.parametrize("overflow", [1001, 1050])
def test_raw_overflow_never_writes(make_run, overflow: int) -> None:
    """Both combined input and single-file bounds fail, never truncate to a plausible result."""

    def extra(exports: dict[str, list[dict]]) -> None:
        first = next(iter(exports.values()))
        first.extend(dict(first[0]) for _ in range(overflow - sum(len(rows) for rows in exports.values())))

    namespace = make_run(extra)
    with pytest.raises(ValueError, match="bound"):
        execute(namespace, *RECORDING)
    assert not [call for call in namespace["calls"] if call[0] == "write"]
    assert not namespace["exits"]


@pytest.mark.parametrize("problem", ["header", "short", "long", "quote", "extra_file", "filename"])
def test_raw_structure_errors_are_explicit(make_run, problem: str) -> None:
    """Strict parse/header/file-selection errors block Bronze rather than losing columns/rows silently."""
    namespace = make_run()
    folder = namespace["raw_folder"]
    path = sorted(folder.glob("*.csv"))[0]
    lines = path.read_text(encoding="utf-8").splitlines(keepends=True)
    if problem == "header":
        lines[0] = lines[0].replace("site_id", "wrong_id")
    elif problem == "short":
        lines[1] = ",".join(lines[1].rstrip().split(",")[:-1]) + "\n"
    elif problem == "long":
        lines[1] = lines[1].rstrip() + ",extra\n"
    elif problem == "quote":
        lines[1] = '"unterminated\n'
    elif problem == "extra_file":
        (folder / "unexpected.json").write_text("{}", encoding="utf-8")
    else:
        path.rename(folder / "inventory_stock_20260831_000000_001.csv")
    if problem != "filename":
        path.write_text("".join(lines), encoding="utf-8")
    with pytest.raises(ValueError, match="CSV|CSV|export"):
        execute(namespace, *RECORDING)
    assert not [call for call in namespace["calls"] if call[0] == "write"]


def test_csv_parser_difference_is_not_silent(make_run) -> None:
    """The exact-record check detects Spark-side loss even if a reader returns success."""
    namespace = make_run()
    original = namespace["bounded_rows"]

    def changed(frame, maximum: int) -> list[dict]:
        rows = original(frame, maximum)
        return rows[:-1] if frame.columns == namespace["RAW_SCHEMA"].names else rows

    namespace["bounded_rows"] = changed
    with pytest.raises(ValueError, match="Spark CSV values/counts"):
        execute(namespace, *RECORDING)
    assert not [call for call in namespace["calls"] if call[0] == "write"]


def test_receipt_records_polaris_commits(make_run) -> None:
    """Write proof: per table, the snapshot ID, row count and metadata location the catalog returned."""
    namespace = make_run()
    execute(namespace, *RECORDING)
    commits = namespace["receipt"]["polaris_commits"]
    assert list(commits) == [name.replace("/", ".") for name in namespace["STAGES"]]
    for name, table in _physical_tables(namespace).items():
        stage = namespace["receipt"]["stages"][name]
        assert commits[name.replace("/", ".")] == {
            "snapshot_id": table.current_snapshot().snapshot_id,
            "row_count": len(_rows(table)),
            "metadata_location": table.metadata_location,
            "committed_at": stage["write_completed_at"],
        }
    assert json.loads(namespace["exits"][0])["polaris_commits"] == commits


@pytest.mark.parametrize("new_execution", [False, True])
def test_used_catalog_refused_without_overwrite(make_run, new_execution: bool) -> None:
    """Tables from a previous run are found through Polaris alone and refused before the source is read."""
    namespace = make_run()
    output = namespace["local_output"]
    execute(namespace, *RECORDING)
    before = {path.relative_to(output): path.read_bytes() for path in output.rglob("*") if path.is_file()}
    if new_execution:
        namespace["EXECUTION_ID"] = str(uuid4())
        run_setup(namespace)
    namespace["calls"].clear()
    del namespace["raw_data"]
    with pytest.raises(FileExistsError, match=r"Polaris bronze, silver or gold namespaces; see docs/setup\.md"):
        execute(namespace, "raw")
    assert namespace["calls"] == [] and "raw_data" not in namespace
    assert before == {path.relative_to(output): path.read_bytes() for path in output.rglob("*") if path.is_file()}


def test_catalog_table_refused_even_with_empty_prefix(make_run) -> None:
    """A table registered in a layer namespace blocks the run, even when its data lives outside iceberg/."""
    namespace = make_run()
    catalog = namespace["local_catalog"]
    catalog.create_namespace("gold")
    elsewhere = namespace["local_output"].parent / "elsewhere"
    catalog.create_table(
        ("gold", "unrelated"), schema=pa.schema([pa.field("n", pa.int64(), False)]), location=elsewhere.as_posix()
    )
    with pytest.raises(FileExistsError, match="already has tables in the Polaris"):
        execute(namespace, "raw")
    assert "raw_data" not in namespace and not any(action == "write" for action, _ in namespace["calls"])


def test_run_never_touches_sibling_prefixes(make_run) -> None:
    """Without any S3 listing, objects outside the five table roots stay untouched and do not block the run."""
    namespace = make_run()
    output = namespace["local_output"]
    sentinels = (
        "staging/inventory_stock_20260901_000000_001.csv",
        "staging/inventory_stock_20260901_000000_002.csv",
        "bronze/br_inventory_stock/_delta_log/00000000000000000000.json",
        "silver/keep",
        "gold/keep",
        "iceberg/keep",
        "iceberg/bronze-other/keep",
        "iceberg/silver-other/keep",
        "iceberg/gold-other/keep",
        "iceberg/platinum/keep",
        "iceberg-other/bronze/keep",
        "outputs/replenishment/runs/old/keep",
        "keep",
    )
    for name in sentinels:
        path = output.joinpath(*name.split("/"))
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"untouched")
    execute(namespace, *RECORDING)
    assert namespace["receipt"]["catalog_tables_before"] == 0
    assert namespace["receipt"]["verified_final_output"]["proposed_units"] == 373
    assert all(output.joinpath(*name.split("/")).read_bytes() == b"untouched" for name in sentinels)


def test_listing_failure_is_not_empty(make_run) -> None:
    """Catalog permission and transport failures propagate without a success-shaped empty-list fallback."""
    namespace = make_run()

    def denied(*_args, **_kwargs):
        raise PermissionError("Disposable local denied listing")

    namespace["local_catalog"].list_namespaces = denied
    with pytest.raises(PermissionError):
        execute(namespace, *RECORDING)
    assert not namespace["exits"] and not [call for call in namespace["calls"] if call[0] == "write"]


def test_existing_table_create_is_second_guard(make_run) -> None:
    """Bypass only the initial guard; the real catalog must still refuse to re-create an existing table."""
    namespace = make_run()
    execute(namespace, "raw", "bronze")
    catalog = namespace["local_catalog"]
    before = catalog.load_table(("bronze", "br_inventory_stock"))
    with pytest.raises((CommitFailedException, TableAlreadyExistsError), match="already exists"):
        execute(namespace, "bronze")
    after = catalog.load_table(("bronze", "br_inventory_stock"))
    assert after.metadata_location == before.metadata_location
    assert [snapshot.snapshot_id for snapshot in after.metadata.snapshots] == [
        snapshot.snapshot_id for snapshot in before.metadata.snapshots
    ]


def test_stale_catalog_commit_is_rejected_without_exposing_rows(make_run) -> None:
    """A competing stale writer cannot publish data after the first writer advances the snapshot."""
    namespace = make_run()
    execute(namespace, "raw", "bronze")
    identifier = ("bronze", "br_inventory_stock")
    writer_table = namespace["local_catalog"].load_table(identifier)
    stale_table = namespace["local_catalogs"][1].load_table(identifier)
    schema = namespace["STAGES"]["bronze/br_inventory_stock"][0]
    visible = _rows(writer_table).slice(0, 1).to_pylist()[0]
    committed = visible | {"_batch_id": "committed-competing-update"}
    rejected = visible | {"_batch_id": "rejected-stale-update"}

    writer_table.append(pa.Table.from_pylist([committed], schema=schema))
    with pytest.raises(CommitFailedException):
        stale_table.append(pa.Table.from_pylist([rejected], schema=schema))

    refreshed = namespace["local_catalogs"][1].load_table(identifier)
    rows = _rows(refreshed).to_pylist()
    assert any(row["_batch_id"] == "committed-competing-update" for row in rows)
    assert not any(row["_batch_id"] == "rejected-stale-update" for row in rows)


def test_output_schemas_are_independently_specified(helpers: dict) -> None:
    """The ten-column proposal contract stays exact, including a real typed zero-row shape."""
    names = [
        "snapshot_date_id",
        "snapshot_date",
        "site_id",
        "product_id",
        "on_hand_units",
        "reorder_point_units",
        "target_stock_units",
        "suggested_units",
        "execution_id",
        "written_at",
    ]
    types = [
        pa.int64(),
        pa.date32(),
        pa.int64(),
        pa.int64(),
        pa.int64(),
        pa.int64(),
        pa.int64(),
        pa.int64(),
        pa.string(),
        pa.timestamp("us", tz="UTC"),
    ]
    required = pa.schema([pa.field(name, kind, nullable=False) for name, kind in zip(names, types, strict=True)])
    assert helpers["PROPOSAL_SCHEMA"].equals(required)
    for name, (required, _, _) in helpers["STAGES"].items():
        empty = pa.Table.from_pylist([], schema=required)
        helpers["verify_readback"](empty, empty, name)
        assert not any(field.nullable for field in required)
