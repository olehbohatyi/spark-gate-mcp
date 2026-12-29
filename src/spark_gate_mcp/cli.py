"""Command line for the human: approve a run, or import a table from Postgres."""

from __future__ import annotations

import argparse
import sys

from spark_gate_mcp.approval.review import ReviewError, review
from spark_gate_mcp.catalog import CATALOG_PATH, REPO_ROOT, CatalogError, load_catalog
from spark_gate_mcp.sandbox import SandboxError
from spark_gate_mcp.sandbox.postgres import ImportFailed, import_table


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="spark-gate-mcp", description=__doc__)
    commands = parser.add_subparsers(required=True, metavar="command")
    approve = commands.add_parser("approve", help="review a run and approve or reject it")
    approve.add_argument("run_id", help="the run that the agent asked to approve")
    approve.set_defaults(run=lambda args: review(args.run_id, REPO_ROOT))
    load = commands.add_parser("import", help="copy a dataset's table from Postgres to its file")
    load.add_argument("dataset", help="a dataset of the catalog that names a table")
    load.set_defaults(run=lambda args: _import(args.dataset))
    args = parser.parse_args(argv)
    try:
        return 0 if args.run(args) else 1
    except (ReviewError, ImportFailed, CatalogError, SandboxError) as e:
        print(e, file=sys.stderr)
        return 1


def _import(name: str) -> bool:
    dataset = load_catalog(CATALOG_PATH).get(name)
    if dataset is None:
        raise ImportFailed(f"There is no dataset {name}.")
    rows = import_table(dataset, REPO_ROOT)
    print(f"{dataset.table}: {rows} rows copied to {dataset.path}")
    return True


if __name__ == "__main__":
    sys.exit(main())
