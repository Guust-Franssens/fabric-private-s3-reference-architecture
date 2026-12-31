"""
purpose: command line for the governance tasks that run inside the OpenMetadata ingestion container
usage:   python -m governance <register|dbt|glossary|check|explain> [options]
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

from governance import check, dbt, explain, glossary, register
from governance.om_client import OpenMetadataError


def main(argv: list[str] | None = None) -> int:
    """Run one task and print a one-line JSON summary (explain prints its readable report); never a secret."""
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="task", required=True)
    reg = sub.add_parser("register", help="register the Polaris tables and the shared raw files")
    reg.add_argument("--snapshot-date", default=register.SNAPSHOT_DATE)
    ingest = sub.add_parser("dbt", help="ingest one engine's dbt artifacts (default: its latest verified S3 run)")
    ingest.add_argument("engine", choices=dbt.ENGINES)
    source = ingest.add_mutually_exclusive_group()
    source.add_argument("--execution-id", help="ingest this run's S3 evidence instead of the latest ingestible run")
    source.add_argument("--artifacts", type=Path, help="ingest an operator-staged folder holding <engine>/ instead")
    sub.add_parser("glossary", help="create the owner, domain and glossary and link them to the tables")
    sub.add_parser("check", help="verify the catalog holds what the demo expects (exit 1 on any problem)")
    why = sub.add_parser("explain", help="answer 'why are we proposing N replenishment units?' from the catalog")
    why.add_argument("--engine", choices=dbt.ENGINES, default="spark")
    why.add_argument("--units", type=int, default=373)
    args = parser.parse_args(argv)
    try:
        if args.task == "register":
            summary = register.run(args.snapshot_date)
        elif args.task == "dbt":
            summary = dbt.run(args.engine, args.artifacts, args.execution_id)
        elif args.task == "glossary":
            summary = glossary.run()
        elif args.task == "explain":
            print("\n".join(explain.run(args.units, args.engine)["report"]))
            return 0
        else:
            summary = check.run()
    except (OpenMetadataError, RuntimeError) as error:
        print(json.dumps({"error": str(error)}))
        return 1
    print(json.dumps({"task": args.task, **summary}))
    return 1 if summary.get("problems") else 0


if __name__ == "__main__":
    sys.exit(main())
