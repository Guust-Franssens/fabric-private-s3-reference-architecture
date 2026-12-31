"""
purpose: command line for the governance tasks that run inside the OpenMetadata ingestion container
usage:   python -m governance <register|check> [options]
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

from governance import check, dbt, glossary, register
from governance.om_client import OpenMetadataError


def main(argv: list[str] | None = None) -> int:
    """Run one task and print a one-line JSON summary (no secret ever appears in it)."""
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="task", required=True)
    reg = sub.add_parser("register", help="register the Polaris tables and the shared raw files")
    reg.add_argument("--snapshot-date", default=register.SNAPSHOT_DATE)
    ingest = sub.add_parser("dbt", help="ingest the dbt artifacts of one engine")
    ingest.add_argument("engine", choices=dbt.ENGINES)
    ingest.add_argument("--artifacts", type=Path, default=Path("/tmp/gov/extra/dbt"))
    sub.add_parser("glossary", help="create the owner, domain and glossary and link them to the tables")
    sub.add_parser("check", help="verify the catalog holds what the demo expects (exit 1 on any problem)")
    args = parser.parse_args(argv)
    try:
        if args.task == "register":
            summary = register.run(args.snapshot_date)
        elif args.task == "dbt":
            summary = dbt.run(args.engine, args.artifacts)
        elif args.task == "glossary":
            summary = glossary.run()
        else:
            summary = check.run()
    except OpenMetadataError as error:
        print(json.dumps({"error": str(error)}))
        return 1
    print(json.dumps({"task": args.task, **summary}))
    return 1 if summary.get("problems") else 0


if __name__ == "__main__":
    sys.exit(main())
