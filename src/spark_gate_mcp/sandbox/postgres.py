"""Copy a Postgres table to the data file of its dataset, over JDBC.

A human starts this from the command line. No agent code is in the container, so it may have a
network and the password. Pipelines read the copy, in a sandbox that has neither.
"""

from __future__ import annotations

import os
import shutil
import tempfile
from pathlib import Path

from pydantic import BaseModel

from spark_gate_mcp.catalog import Dataset
from spark_gate_mcp.catalog.sample import safe_text
from spark_gate_mcp.sandbox.runner import (
    Limits,
    SandboxResult,
    SandboxStatus,
    _read_json,
    _run_job,
    empty_directory,
)

IMAGE = "spark-gate-mcp-postgres"
SETTINGS = tuple(f"SPARK_GATE_MCP_POSTGRES_{name}" for name in ("URL", "USER", "PASSWORD"))
NETWORK_ENV = "SPARK_GATE_MCP_POSTGRES_NETWORK"
LIMITS = Limits(timeout_s=600)
MAX_ERROR_CHARS = 500


class ImportFailed(Exception):
    """The table was not copied; the old file is unchanged."""


class _ImportReport(BaseModel):
    row_count: int


def import_table(dataset: Dataset, root: Path) -> int:
    """Replace the dataset's file with the current rows of its table. Returns their number."""
    if dataset.table is None:
        raise ImportFailed(f"Dataset {dataset.id} has no table in the catalog.")
    if missing := [name for name in SETTINGS if not os.environ.get(name)]:
        raise ImportFailed(f"Set {', '.join(missing)}.")
    spec = {
        "mode": "import",
        "table": dataset.table,
        "columns": [c.model_dump(include={"name", "type", "nullable"}) for c in dataset.columns],
    }
    network = [
        *("--network", os.environ.get(NETWORK_ENV) or "bridge"),
        # The name of this computer inside a container; Docker on Linux does not define it.
        *("--add-host", "host.docker.internal:host-gateway"),
        # Names only: docker takes the values from the environment, not from its arguments.
        *(arg for name in SETTINGS for arg in ("--env", name)),
    ]
    with tempfile.TemporaryDirectory(prefix="spark-gate-mcp-") as tmp:
        staging = Path(tmp).resolve()
        try:
            result = _run_job(
                spec,
                {},
                [],
                staging=staging,
                expected="report.json",
                limits=LIMITS,
                image=IMAGE,
                network=network,
            )
            report = _read_json(staging / "report.json", _ImportReport)
            if result.status is not SandboxStatus.OK or report is None:
                raise ImportFailed(_why(result))
            _replace(root / dataset.path, sorted((staging / "output").glob("part-*.json")))
        finally:
            empty_directory(staging)
    return report.row_count


def _why(result: SandboxResult) -> str:
    if result.error:
        return safe_text(f"{result.error.type}: {result.error.text}", MAX_ERROR_CHARS)
    return f"The import ended with: {result.status}."


def _replace(target: Path, parts: list[Path]) -> None:
    """Put the new file in place at once. An empty table has no parts."""
    target.parent.mkdir(parents=True, exist_ok=True)
    # Private like every temporary file: the rows may hold personal data.
    with tempfile.NamedTemporaryFile(dir=target.parent, prefix=".import-", delete=False) as new:
        try:
            for part in parts:
                with part.open("rb") as f:
                    shutil.copyfileobj(f, new)
            new.close()
            os.replace(new.name, target)
        except BaseException:
            Path(new.name).unlink(missing_ok=True)
            raise
