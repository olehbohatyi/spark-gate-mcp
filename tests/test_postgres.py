"""Importing a table: from a real Postgres in a container to a file that pipelines can read."""

import json
import subprocess
import time
import uuid
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
from pydantic import ValidationError

from spark_gate_mcp import cli
from spark_gate_mcp.catalog import Dataset
from spark_gate_mcp.catalog.sample import read_sample
from spark_gate_mcp.sandbox import SandboxStatus, profile_output, run_transform
from spark_gate_mcp.sandbox.postgres import (
    NETWORK_ENV,
    SETTINGS,
    ImportFailed,
    _replace,
    import_table,
)

# 18.4-alpine3.23
SERVER = "postgres@sha256:996d0920e4ff9df1fc19dacb904492f3c1ec0ec1cc338f0ad7123be7731c5f5e"
PASSWORD = "only-for-this-test"
COLUMNS = {
    "id": "bigint",
    "name": "string",
    "net": "decimal(18,2)",
    "ratio": "double",
    "day": "date",
    "at": "timestamp",
    "active": "boolean",
}
TABLE = """
CREATE SCHEMA erp;
CREATE TABLE erp."order" (
    id bigint, name text, net numeric(18,2), ratio float8, day date, at timestamptz,
    active boolean, secret text
);
INSERT INTO erp."order" VALUES
    (2, E'two "quoted"\\nlines', 12345678901234.56, 0.1, '2026-03-01',
     '2026-03-01 10:00:00.123456+02', true, 'not in the catalog'),
    (1, 'one', 0.10, NULL, NULL, NULL, false, 'not in the catalog');
CREATE TABLE erp.empty (id bigint);
"""


def dataset(table: str | None = "erp.order", nullable: bool = True, **columns: str) -> Dataset:
    return Dataset.model_validate(
        {
            "id": "orders",
            "description": "Orders",
            "format": "json",
            "path": "data/postgres/orders.json",
            "table": table,
            "columns": [
                {"name": n, "type": t, "nullable": nullable}
                for n, t in (columns or COLUMNS).items()
            ],
        }
    )


def docker(*args: str, **kwargs: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["docker", *args], capture_output=True, text=True, **kwargs)  # type: ignore[call-overload]


@pytest.fixture(scope="module")
def server() -> Iterator[str]:
    """A Postgres on a network of its own. Returns the name of both."""
    name = f"spark-gate-mcp-test-{uuid.uuid4().hex[:12]}"
    assert docker("network", "create", "--internal", name).returncode == 0
    try:
        options = ["--detach", "--rm", "--name", name, "--network", name]
        secret = ["--env", f"POSTGRES_PASSWORD={PASSWORD}"]
        started = docker("run", *options, *secret, "--tmpfs", "/var/lib/postgresql", SERVER)
        assert started.returncode == 0, started.stderr
        psql = ["exec", "--interactive", name, "psql", "-U", "postgres", "-h", "127.0.0.1"]
        deadline = time.monotonic() + 60
        # Over TCP: the server that only prepares the database listens on a socket.
        while docker(*psql, "-c", "SELECT 1").returncode:
            assert time.monotonic() < deadline, docker("logs", name).stderr
            time.sleep(0.5)
        done = docker(*psql, "-v", "ON_ERROR_STOP=1", input=TABLE)
        assert done.returncode == 0, done.stderr
        yield name
    finally:
        docker("rm", "--force", "--volumes", name)
        docker("network", "rm", name)


@pytest.fixture
def connected(server: str, monkeypatch: pytest.MonkeyPatch) -> None:
    values = (f"jdbc:postgresql://{server}:5432/postgres", "postgres", PASSWORD)
    for name, value in zip(SETTINGS, values, strict=True):
        monkeypatch.setenv(name, value)
    monkeypatch.setenv(NETWORK_ENV, server)


@pytest.mark.sandbox
@pytest.mark.postgres
def test_a_table_becomes_an_input(connected: None, tmp_path: Path) -> None:
    orders = dataset()
    assert import_table(orders, tmp_path) == 2
    file = tmp_path / orders.path
    first = file.read_bytes()
    assert b"not in the catalog" not in first
    assert [json.loads(line)["id"] for line in first.splitlines()] == [1, 2]
    assert read_sample(orders, tmp_path)[1]["net"] == "12345678901234.56"
    # The same rows give the same file, so importing again does not revoke an approval.
    assert import_table(orders, tmp_path) == 2
    assert file.read_bytes() == first

    code = "def transform(inputs):\n    return inputs['orders']\n"
    result = run_transform(code, [orders], root=tmp_path, staging=tmp_path / "staging")
    assert result.status is SandboxStatus.OK, result.log
    assert result.output is not None
    _, profile = profile_output(result.output)
    assert profile is not None
    assert {c.name: c.type for c in profile.columns} == COLUMNS
    assert sorted(profile.rows, key=str) == [
        ["1", "one", "0.10", None, None, None, "false"],
        [
            *("2", 'two "quoted"\nlines', "12345678901234.56", "0.1", "2026-03-01"),
            *("2026-03-01 08:00:00.123456", "true"),
        ],
    ]


@pytest.mark.sandbox
@pytest.mark.postgres
@pytest.mark.parametrize(
    ("wanted", "message"),
    [
        (dataset(net="decimal(18,4)", gone="string"), "net is decimal(18,2), the catalog says"),
        (dataset(nullable=False, id="bigint", day="date"), "there are some in: day"),
        (dataset("erp.nothing"), "erp.nothing"),
    ],
)
def test_a_table_that_does_not_fit_is_refused(
    connected: None, tmp_path: Path, wanted: Dataset, message: str
) -> None:
    file = tmp_path / wanted.path
    file.parent.mkdir(parents=True)
    file.write_text("old")
    with pytest.raises(ImportFailed) as e:
        import_table(wanted, tmp_path)
    assert message in str(e.value)
    assert PASSWORD not in str(e.value)
    assert [p.read_text() for p in file.parent.iterdir()] == ["old"]


@pytest.mark.sandbox
@pytest.mark.postgres
def test_an_empty_table_is_an_empty_file(connected: None, tmp_path: Path) -> None:
    empty = dataset("erp.empty", id="bigint")
    assert import_table(empty, tmp_path) == 0
    assert (tmp_path / empty.path).read_bytes() == b""


# --- Without a database --------------------------------------------------------------


def test_the_command_needs_a_table_and_a_connection(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    for name in SETTINGS:
        monkeypatch.delenv(name, raising=False)
    assert cli.main(["import", "nothing"]) == 1
    assert "no dataset nothing" in capsys.readouterr().err
    assert cli.main(["import", "customers"]) == 1
    assert "no table in the catalog" in capsys.readouterr().err
    with pytest.raises(ImportFailed, match=f"Set {', '.join(SETTINGS)}"):
        import_table(dataset(), Path())


def test_the_password_is_not_an_argument(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    for name in SETTINGS:
        monkeypatch.setenv(name, PASSWORD)
    seen: list[str] = []

    def popen(command: list[str], **_: object) -> None:
        seen.extend(command)
        raise OSError("stop here")

    monkeypatch.delenv(NETWORK_ENV, raising=False)
    monkeypatch.setattr("spark_gate_mcp.sandbox.runner.subprocess.Popen", popen)
    with pytest.raises(Exception, match="stop here"):
        import_table(dataset(), tmp_path)
    assert SETTINGS[2] in seen
    assert PASSWORD not in " ".join(seen)
    assert seen[seen.index("--network") + 1] == "bridge"


def test_a_failed_copy_leaves_the_old_file(tmp_path: Path) -> None:
    target = tmp_path / "orders.json"
    target.write_text("old")
    with pytest.raises(FileNotFoundError):
        _replace(target, [tmp_path / "missing"])
    assert [p.name for p in tmp_path.iterdir()] == ["orders.json"]
    assert target.read_text() == "old"


@pytest.mark.parametrize("table", ['a"; DROP TABLE x', "a.b.c", "(SELECT 1) x", ""])
def test_a_table_is_only_a_name(table: str) -> None:
    with pytest.raises(ValidationError, match="must look like"):
        dataset(table)


def test_a_table_needs_the_json_format() -> None:
    fields: Callable[[], dict] = dataset().model_dump
    with pytest.raises(ValidationError, match="must have format json"):
        Dataset.model_validate(fields() | {"format": "csv", "path": "data/orders.csv"})
