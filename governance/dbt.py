"""
purpose: ingest one engine's dbt artifacts (manifest, run results, optional catalog) into OpenMetadata: model lineage,
         descriptions, tags and one test case with its latest result per dbt test
usage:   python -m governance dbt <spark|polars> --artifacts /tmp/gov/extra/dbt   (inside the ingestion container)

The tables must already exist (python -m governance register). The Spark manifest has no database, so the lookup
searches across databases; the _polars tables keep their own names, so the engines never share an output table.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from governance.om_client import OpenMetadata
from governance.register import DB_SERVICE

ENGINES = ("spark", "polars")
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


def run(engine: str, artifacts: Path) -> dict[str, Any]:
    """Run the dbt workflow for one engine; fail if any step reports a failure."""
    if engine not in ENGINES:
        raise ValueError(f"engine must be one of {ENGINES}")
    # Only the OpenMetadata ingestion image ships this package, so it is imported where it is used.
    from metadata.workflow.metadata import MetadataWorkflow  # pylint: disable=import-error,import-outside-toplevel

    directory = artifacts / engine
    om = OpenMetadata()
    token = om._http.headers["Authorization"].split(" ", 1)[1]  # pylint: disable=protected-access
    workflow = MetadataWorkflow.create(workflow_config(directory, token, os.environ["OM_URL"]))
    workflow.execute()
    summary = {
        "engine": engine,
        "failures": [
            {"step": step.__class__.__name__, "count": len(step.get_status().failures)}
            for step in workflow.steps
            if step.get_status().failures
        ],
        "records": {step.__class__.__name__: len(step.get_status().records) for step in workflow.steps},
    }
    workflow.stop()
    return summary
