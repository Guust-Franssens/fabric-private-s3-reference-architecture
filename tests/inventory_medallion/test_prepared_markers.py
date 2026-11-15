"""Exercise the actual Raw guard and unchanged local Delta persistence with the measured marker shape."""

import copy

import pytest

from .support import RECORDING, execute

MARKERS = [{"path": layer, "size_bytes": 0, "kind": "File"} for layer in ("bronze", "gold", "silver")]


@pytest.mark.parametrize("prepared", [False, True])
def test_empty_or_exact_prepared_output_retains_outcome(make_run, prepared: bool) -> None:
    """Scoped selectors return three File/0 markers, not any existing Delta tables."""
    namespace = make_run()
    listing = namespace["list_run_objects"]
    if prepared:
        for layer in ("bronze", "silver", "gold"):
            (namespace["local_output"] / layer).mkdir(parents=True, exist_ok=True)
        namespace["list_run_objects"] = lambda: list(reversed(copy.deepcopy(MARKERS)))
    execute(namespace, "raw")
    namespace["list_run_objects"] = listing
    execute(namespace, *RECORDING[1:])
    assert namespace["receipt"]["listed_entries_before"] == (3 if prepared else 0)
    assert namespace["receipt"]["prepared_layer_markers"] == (3 if prepared else 0)
    assert namespace["receipt"]["counts"] == {
        "raw": 146,
        "duplicate": 1,
        "rejected": 1,
        "silver": 144,
        "site_summary": 6,
        "proposals": 7,
    }
    assert namespace["receipt"]["verified_final_output"]["proposed_units"] == 373
    writes = [call for call in namespace["calls"] if call[0] == "write"]
    with pytest.raises(FileExistsError, match="already has objects"):
        execute(namespace, "raw")
    assert len([call for call in namespace["calls"] if call[0] == "write"]) == len(writes) == 5


@pytest.mark.parametrize(
    "listing",
    [
        None,
        {},
        (),
        [None],
        MARKERS[:1],
        [{"path": layer, "size_bytes": None, "kind": "Directory"} for layer in ("bronze", "gold", "silver")],
        MARKERS + [{"path": layer, "size_bytes": None, "kind": "Directory"} for layer in ("bronze", "gold", "silver")],
        MARKERS[:-1],
        MARKERS + [MARKERS[0]],
        MARKERS[:-1] + [MARKERS[0]],
        MARKERS[:-1] + [{"path": "bronze", "size_bytes": 0, "kind": "File"}],
        MARKERS[:-1] + [{"path": "silver", "size_bytes": 1, "kind": "File"}],
        MARKERS[:-1] + [{"path": "silver", "size_bytes": False, "kind": "File"}],
        MARKERS[:-1] + [{"path": "silver", "size_bytes": "0", "kind": "File"}],
        MARKERS[:-1] + [{"path": "silver/", "size_bytes": 0, "kind": "File"}],
        MARKERS[:-1] + [{"path": ["silver"], "size_bytes": 0, "kind": "File"}],
        MARKERS[:-1] + [{"path": "silver", "size_bytes": None, "kind": "Unknown"}],
        MARKERS[:-1] + [{"path": "silver", "kind": "File"}],
        MARKERS[:-1] + [{"path": "silver", "size_bytes": 0, "kind": "File", "unknown": True}],
        MARKERS[1:] + [{"path": "bronze", "size_bytes": 0, "kind": "Directory"}],
        MARKERS + [{"path": "bronze/_delta_log", "size_bytes": None, "kind": "Directory"}],
        MARKERS + [{"path": "gold/partial.parquet", "size_bytes": 1, "kind": "File"}],
        MARKERS + [{"path": "_ignored", "size_bytes": 0, "kind": "File"}],
        MARKERS + [{"path": "extra", "size_bytes": None, "kind": "Directory"}],
    ],
)
def test_prepared_guard_rejects_any_other_listing(make_run, listing: object) -> None:
    """No broad prefix, underscore, duplicate, malformed-value or partial-data exemption."""
    namespace = make_run()
    namespace["list_run_objects"] = lambda: copy.deepcopy(listing)
    with pytest.raises(FileExistsError, match="already has objects"):
        execute(namespace, "raw")
    assert "raw_data" not in namespace
    assert not any(action == "write" for action, _ in namespace["calls"])
