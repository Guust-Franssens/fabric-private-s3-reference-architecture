"""
purpose: ingest one engine's dbt artifacts (manifest, run results, optional catalog) into OpenMetadata: model lineage,
         descriptions, tags and one test case with its latest result per dbt test
usage:   python -m governance dbt <spark|polars> [--execution-id <id>]          (inside the ingestion container)
         python -m governance dbt <spark|polars> --artifacts /tmp/gov/extra/dbt (operator-staged alternative)

By default the artifacts are a notebook run's evidence in S3 (the latest ingestible run, or --execution-id), verified
against the run's receipt by governance.evidence and written to a temporary folder that is removed afterwards.

The tables must already exist (python -m governance register). The Spark manifest has no database, so the lookup
searches across databases; the _polars tables keep their own names, so the engines never share an output table.
"""

from __future__ import annotations

import os
from pathlib import Path
import tempfile
from typing import Any

from governance import evidence
from governance.om_client import OpenMetadata
from governance.register import DB_SERVICE

ENGINES = evidence.ENGINES
ARTIFACTS = {"manifest": "manifest.json", "run_results": "run_results.json", "catalog": "catalog.json"}


def workflow_config(directory: Path, token: str, url: str) -> dict[str, Any]:
    """The OpenMetadata dbt workflow for one folder of artifacts; catalog.json is optional."""
    source: dict[str, Any] = {
        "dbtConfigType": "local",
        "dbtManifestFilePath": str(directory / ARTIFACTS["manifest"]),
        "dbtRunResultsFilePath": str(directory / ARTIFACTS["run_results"]),
    }
    if (directory / ARTIFACTS["catalog"]).is_file():
        source["dbtCatalogFilePath"] = str(directory / ARTIFACTS["catalog"])
    return {
        "source": {
            "type": "dbt",
            "serviceName": DB_SERVICE,
            "sourceConfig": {
                "config": {
                    "type": "DBT",
                    "dbtConfigSource": source,
                    "dbtUpdateDescriptions": True,
                    "dbtUpdateOwners": True,
                    "includeTags": True,
                    "searchAcrossDatabases": True,
                    "dbtClassificationName": "dbtTags",
                }
            },
        },
        "sink": {"type": "metadata-rest", "config": {}},
        "workflowConfig": {
            "loggerLevel": "WARN",
            "openMetadataServerConfig": {
                "hostPort": f"{url.rstrip('/')}/api",
                "authProvider": "openmetadata",
                "securityConfig": {"jwtToken": token},
            },
        },
    }


def _ingest(directory: Path) -> dict[str, Any]:
    """Run the dbt workflow on one folder of artifacts and report every step's records and failures."""
    # Only the OpenMetadata ingestion image ships this package, so it is imported where it is used.
    from metadata.workflow.metadata import MetadataWorkflow  # pylint: disable=import-error,import-outside-toplevel

    om = OpenMetadata()
    token = om._http.headers["Authorization"].split(" ", 1)[1]  # pylint: disable=protected-access
    workflow = MetadataWorkflow.create(workflow_config(directory, token, os.environ["OM_URL"]))
    workflow.execute()
    summary = {
        "failures": [
            {"step": step.__class__.__name__, "count": len(step.get_status().failures)}
            for step in workflow.steps
            if step.get_status().failures
        ],
        "records": {step.__class__.__name__: len(step.get_status().records) for step in workflow.steps},
    }
    workflow.stop()
    return summary


def run(engine: str, artifacts: Path | None = None, execution_id: str | None = None) -> dict[str, Any]:
    """Ingest a local <artifacts>/<engine> folder, or else one run's verified S3 evidence (latest ingestible run)."""
    if engine not in ENGINES:
        raise ValueError(f"engine must be one of {ENGINES}")
    if artifacts is not None:
        if execution_id is not None:
            raise ValueError("an execution id selects S3 evidence; it cannot be combined with a local folder")
        return {"engine": engine, "source": "local", **_ingest(artifacts / engine)}
    with tempfile.TemporaryDirectory(prefix="dbt-evidence-") as work:
        fetched = evidence.fetch(engine, Path(work), execution_id)
        # run_status is top level on purpose: a failed run is ingested (its test failures are the demo) but must show.
        return {
            "engine": engine,
            "source": "s3",
            "run_status": fetched["run_status"],
            "evidence": fetched,
            **_ingest(Path(work)),
        }
