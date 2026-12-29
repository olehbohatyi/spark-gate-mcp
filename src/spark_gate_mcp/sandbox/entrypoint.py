"""Runs inside the sandbox container, in one of four modes set by ``job.json``:

- ``transform``: load the inputs, call the pipeline's ``transform``, write Parquet;
- ``tests``: run the agent's pytest module and report the results;
- ``profile``: describe a finished output;
- ``measure``: measure a finished output against its contract, for gates G3 to G6.

No agent code runs in the last two modes. In the first two it shares the process, so nothing
they report can be trusted: the container is the boundary. The runner mounts this file, so it
must not import ``spark_gate_mcp``.
"""

import json
import os
import re
import sys
import traceback
from decimal import Decimal
from functools import reduce
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path

import pytest

PIPELINE = Path("/job/pipeline.py")
TESTS = Path("/job/test_pipeline.py")
JOB = Path("/job/job.json")
INPUTS = Path("/inputs")
OUTPUT = "/staging/output"
REPORT = Path("/staging/report.json")
ERROR = Path("/staging/error.json")

REPEAT_SEED = 7
JDBC_DRIVER = "/opt/postgresql.jar"
MAX_TEXT_CHARS = 4000
MAX_FAILURES = 20
MAX_COLUMNS = 50
MAX_SAMPLE_CHARS = 500
MAX_NAME_CHARS = 200
MAX_UNEXPECTED = 10

# PII is compared as letters and digits only, so other punctuation or case does not hide it.
# Shorter values must be the whole cell; numbers match only values with this many digits.
MIN_PARTIAL_CHARS = 4
MIN_NUMBER_DIGITS = 7

WORKER_ERROR = re.compile(r"^([A-Za-z_][\w.]*)(?::[ \n]|$)", re.MULTILINE)
# Spark runs lazily, so an error may surface in the final write. Spark then names the call.
CALL_SITE = re.compile(r"was called from\n(/job/(?:test_)?pipeline\.py):(\d+)")
WORKER_LINE = re.compile(r'File "(/job/(?:test_)?pipeline\.py)", line (\d+)')


def start_spark(job):
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.master(f"local[{job['cores']}]")
        .appName("spark-gate-mcp-sandbox")
        .config("spark.driver.memory", f"{job['heap_mb']}m")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.shuffle.partitions", str(job["cores"]))
        .config("spark.sql.session.timeZone", "UTC")
    )
    if job["mode"] == "import":
        builder = builder.config("spark.driver.extraClassPath", JDBC_DRIVER)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def load_pipeline():
    from pyspark import cloudpickle

    spec = spec_from_file_location("pipeline", PIPELINE)
    module = module_from_spec(spec)
    sys.modules["pipeline"] = module
    spec.loader.exec_module(module)
    if not callable(getattr(module, "transform", None)):
        raise TypeError("the pipeline must define transform(inputs)")
    # Spark's Python workers cannot import the module, so UDFs carry their code with them.
    cloudpickle.register_pickle_by_value(module)
    return module


def describe(error):
    """What went wrong, for the host to turn into a message. May quote input data."""
    text = str(error)
    name = type(error).__name__
    condition = error.getCondition() if hasattr(error, "getCondition") else None
    file = line = None
    for frame, number in traceback.walk_tb(error.__traceback__):
        if frame.f_code.co_filename in (str(PIPELINE), str(TESTS)):
            file, line = frame.f_code.co_filename, number
    if file is None and (site := CALL_SITE.search(text)):
        file, line = site[1], int(site[2])
    if name == "PythonException":  # a UDF failed; its traceback is in the text
        frames = WORKER_LINE.findall(text)
        if frames:
            file, line = frames[-1][0], int(frames[-1][1])
        trace = text.rpartition("Traceback (most recent call last):")[2]
        found = WORKER_ERROR.search(trace)
        if found:
            name, text, condition = found[1], trace[found.start() :], None
            text = text.removeprefix(name).removeprefix(":").strip()
    elif isinstance(error, SyntaxError) and error.filename == str(PIPELINE):
        file, line = error.filename, error.lineno
    return {
        "type": name[:MAX_NAME_CHARS],
        "condition": condition,
        "text": text[:MAX_TEXT_CHARS],
        "file": Path(file).name if file else None,
        "line": line,
    }


def load_inputs(spark, job):
    from pyspark.sql.functions import rand

    inputs = {}
    for item in job["inputs"]:
        # FAILFAST: a value that does not fit its declared type is an error, not a null.
        reader = spark.read.schema(item["schema"]).option("mode", "FAILFAST")
        if item["format"] == "csv":
            # enforceSchema=false makes Spark compare the header with the schema.
            reader = reader.option("header", True).option("enforceSchema", False)
        path = str(INPUTS / item["file"])
        frame = reader.format(item["format"]).load(path)
        if job.get("repeat"):  # files have no order that a pipeline may rely on
            frame = frame.orderBy(rand(REPEAT_SEED))
        inputs[item["id"]] = frame
    return inputs


def run_transform(job):
    from pyspark.sql import DataFrame

    spark = start_spark(job)
    inputs = load_inputs(spark, job)
    result = load_pipeline().transform(inputs)
    if not isinstance(result, DataFrame):
        raise TypeError(f"transform must return a DataFrame, got {type(result).__name__}")
    result.write.parquet(OUTPUT)
    spark.stop()


class TestReporter:
    """A pytest plugin: provides the ``spark`` fixture and collects the results."""

    __test__ = False

    def __init__(self, spark):
        self.passed = self.failed = self.skipped = 0
        self.failures = []
        self.session = spark

    @pytest.fixture(scope="session")
    def spark(self):
        return self.session

    def add_failure(self, test, error):
        self.failed += 1
        if len(self.failures) < MAX_FAILURES:
            self.failures.append({"test": test[:MAX_NAME_CHARS], "error": error})

    def pytest_collectreport(self, report):
        if report.failed:
            text = str(report.longrepr)
            lines = [x[1:].strip() for x in text.splitlines() if x.startswith("E ")]
            name, _, rest = (lines[-1] if lines else text).partition(": ")
            error = {
                "type": name[:MAX_NAME_CHARS],
                "text": rest[:MAX_TEXT_CHARS],
            }
            self.add_failure("(import)", error)

    def pytest_collection_modifyitems(self, items):
        from pyspark import cloudpickle

        for module in {item.module for item in items}:
            sys.modules.setdefault(module.__name__, module)
            cloudpickle.register_pickle_by_value(module)

    @pytest.hookimpl(wrapper=True)
    def pytest_runtest_makereport(self, item, call):
        report = yield
        if report.failed:
            error = call.excinfo and call.excinfo.value
            if error is None:  # e.g. a strict xfail that passed
                error = AssertionError(str(report.longrepr))
            self.add_failure(item.name, describe(error))
        elif report.skipped:
            self.skipped += 1
        elif report.when == "call":
            self.passed += 1
        return report


def run_tests(job):
    spark = start_spark(job)
    load_pipeline()
    reporter = TestReporter(spark)
    options = ["-p", "no:cacheprovider", "--noconftest", "-c", "/dev/null", "--rootdir", "/job"]
    code = pytest.main([*options, "--import-mode=importlib", "-q", str(TESTS)], [reporter])
    if code not in (0, 1, 2, 5):  # passed, failed, interrupted by an import error, no tests
        raise RuntimeError(f"pytest ended with {code!r}")
    report = {n: getattr(reporter, n) for n in ("passed", "failed", "skipped", "failures")}
    REPORT.write_text(json.dumps(report), encoding="utf-8")
    spark.stop()


def run_profile(job):
    from pyspark.sql import functions as F

    spark = start_spark(job)
    table = spark.read.parquet("/output")
    fields = table.schema.fields[:MAX_COLUMNS]
    # Agent code picked the names, so address the columns by position.
    names = [f"c{i}" for i in range(len(table.columns))]
    table = table.toDF(*names)
    texts = [F.col(n).cast("string") for n in names[: len(fields)]]
    counts = table.agg(
        F.count(F.lit(1)),
        *(F.count(F.when(F.col(n).isNull(), 1)) for n in names[: len(fields)]),
        *(F.count_distinct(t) for t in texts),
    ).first()
    nulls, distinct = counts[1 : 1 + len(fields)], counts[1 + len(fields) :]
    rows = table.select(*(F.substring(t, 1, MAX_SAMPLE_CHARS) for t in texts)).limit(job["rows"])
    report = {
        "row_count": counts[0],
        "column_count": len(names),
        "columns": [
            {
                "name": f.name[:MAX_NAME_CHARS],
                "type": f.dataType.simpleString()[:MAX_NAME_CHARS],
                "nulls": n,
                "distinct": d,
            }
            for f, n, d in zip(fields, nulls, distinct, strict=True)
        ],
        "rows": [list(row) for row in rows.collect()],
    }
    REPORT.write_text(json.dumps(report), encoding="utf-8")
    spark.stop()


def run_import(job):
    """Copy a Postgres table to one JSON Lines file. The only mode with a network."""
    from pyspark.sql import functions as F

    spark = start_spark(job)
    table = (
        spark.read.format("jdbc")
        .option("driver", "org.postgresql.Driver")
        .option("url", os.environ["SPARK_GATE_MCP_POSTGRES_URL"])
        .option("user", os.environ["SPARK_GATE_MCP_POSTGRES_USER"])
        .option("password", os.environ["SPARK_GATE_MCP_POSTGRES_PASSWORD"])
        .option("dbtable", ".".join(f'"{part}"' for part in job["table"].split(".")))
        .option("fetchsize", 10000)
        .load()
    )
    actual = {f.name: f.dataType.simpleString() for f in table.schema.fields}
    problems = [
        f"column {c['name']} is {actual.get(c['name'], 'missing')}, the catalog says {c['type']}"
        for c in job["columns"]
        if actual.get(c["name"]) != c["type"]
    ]
    if problems:
        raise ValueError("; ".join(problems))
    names = [c["name"] for c in job["columns"]]
    # JSON has no decimal, and Spark would cut a timestamp to milliseconds.
    exact = [
        F.col(n).cast("string").alias(n) if actual[n].startswith(("decimal", "timestamp")) else n
        for n in names
    ]
    # Sorted, so that the same rows always give the same file and the same hash.
    rows = table.select(exact).repartition(1).sortWithinPartitions(*names)
    rows.write.json(OUTPUT)
    # Check what was written, not the table: it may have changed since.
    schema = ", ".join(f"`{c['name']}` {c['type']}" for c in job["columns"])
    copy = spark.read.schema(schema).option("mode", "FAILFAST").json(OUTPUT)
    required = [c["name"] for c in job["columns"] if not c["nullable"]]
    counts = copy.agg(
        F.count(F.lit(1)), *(F.count(F.when(F.col(n).isNull(), 1)) for n in required)
    ).first()
    nulls = [n for n, found in zip(required, counts[1:], strict=True) if found]
    if nulls:
        raise ValueError(f"the catalog allows no nulls, but there are some in: {', '.join(nulls)}")
    REPORT.write_text(json.dumps({"row_count": counts[0]}), encoding="utf-8")
    spark.stop()


def run_measure(job):
    spark = start_spark(job)
    table = spark.read.parquet("/output")
    others = {
        name: spark.read.parquet(f"/{name}") for name in ("repeated", "previous") if job[name]
    }
    report = measure(table, load_inputs(spark, job), job["contract"], job["pii"], **others)
    REPORT.write_text(json.dumps(report), encoding="utf-8")
    spark.stop()


def measure(table, inputs, contract, pii, repeated=None, previous=None):
    """Collect the facts gates G3 to G8 need. The host decides what they mean.

    ``pii`` maps an input to its PII columns. No cell of the output is part of the result.
    A gate whose measurement fails gets an entry in ``errors`` instead.
    """
    fields = table.schema.fields
    original = table
    # Agent code picked the names, so address the columns by position.
    table = table.toDF(*(f"c{i}" for i in range(len(fields))))
    names = {f.name: f"c{i}" for i, f in enumerate(fields)}
    types = {f.name: f.dataType.simpleString() for f in fields}
    wanted = {c["name"]: c["type"] for c in contract["columns"]}
    # A second column with the same name is not in the contract either.
    all_names = [f.name for f in fields]
    unexpected = [n for i, n in enumerate(all_names) if n not in wanted or n in all_names[:i]]
    forbidden = {n.casefold() for n in contract["forbidden_columns"]}
    report = {
        "types": {n: types[n][:MAX_NAME_CHARS] if n in types else None for n in wanted},
        "unexpected": [n[:MAX_NAME_CHARS] for n in unexpected[:MAX_UNEXPECTED]],
        "unexpected_count": len(unexpected),
        "forbidden": sorted({n.casefold() for n in types} & forbidden),
        "errors": {},
    }
    # Rules make sense only for columns of the right type. G3 fails for the others.
    usable = {n: names[n] for n, type_ in wanted.items() if types.get(n) == type_}
    steps = {
        "G4": ("columns", lambda: measure_columns(table, usable, inputs, contract)),
        "G5": ("totals", lambda: measure_totals(table, usable, inputs, contract)),
        "G6": ("pii", lambda: find_pii(table, all_names, inputs, pii)),
    }
    if repeated is not None:
        steps["G7"] = ("repeated", lambda: compare_runs(original, repeated))
    if previous is not None:
        steps["G8"] = ("history", lambda: measure_history(table, usable, previous, contract))
    for gate, (key, step) in steps.items():
        try:
            report[key] = step()
        except Exception as e:
            traceback.print_exc()
            report["errors"][gate] = describe(e)
    return report


def measure_columns(table, usable, inputs, contract):
    from pyspark.sql import functions as F

    rules = [c for c in contract["columns"] if c["name"] in usable]
    if not rules:
        return {}

    def count_if(condition):
        return F.count(F.when(condition, 1))

    def outside(rule):
        col, bad = F.col(usable[rule["name"]]), F.lit(False)
        if rule["min"] is None and rule["max"] is None:
            return bad
        if rule["type"] == "double":
            bad = F.isnan(col)  # Spark sorts NaN above every number
        if rule["min"] is not None:
            bad = bad | (col < exact(rule["min"]))
        if rule["max"] is not None:
            bad = bad | (col > exact(rule["max"]))
        return bad

    def exact(bound):
        return F.lit(Decimal(format(Decimal(str(bound)), "f")))

    facts = []
    for rule in rules:
        col = F.col(usable[rule["name"]])
        facts += [
            count_if(col.isNull()),
            F.count(col) - F.count_distinct(col),
            count_if(outside(rule)),
        ]
    row = table.agg(*facts).first()
    result = {}
    for i, rule in enumerate(rules):
        nulls, repeated, out_of_range = row[3 * i : 3 * i + 3]
        orphans = 0
        if rule["references"]:
            dataset, key = rule["references"].split(".")
            known = inputs[dataset].select(F.col(key).cast("string").alias("k")).distinct()
            col = F.col(usable[rule["name"]])
            values = table.filter(col.isNotNull()).select(col.cast("string").alias("k"))
            orphans = values.join(known, "k", "left_anti").count()
        result[rule["name"]] = {
            "nulls": nulls,
            "repeated": repeated,
            "out_of_range": out_of_range,
            "orphans": orphans,
        }
    return result


def total(frame, function, column):
    from pyspark.sql import functions as F

    col = F.lit(1) if column is None else F.col(column)
    value = F.sum(col) if function == "sum" else F.count(col)
    return frame.agg(value.cast("string")).first()[0]


def compare_runs(table, again):
    """How many rows only the first and only the second run has."""
    from pyspark.sql import functions as F

    def as_text(frame):
        columns = []
        for i, field in enumerate(frame.schema.fields):
            col = F.col(f"c{i}")
            if field.dataType.typeName() in ("float", "double"):
                # The last digits of a sum depend on the order of its rows.
                col = F.when(col.isNotNull(), F.format_string("%.9e", col.cast("double")))
            columns.append(col.cast("string"))
        return frame.toDF(*(f"c{i}" for i in range(len(columns)))).select(columns)

    if table.schema.simpleString() != again.schema.simpleString():
        return [table.count(), again.count()]
    first, second = as_text(table), as_text(again)
    return [first.exceptAll(second).count(), second.exceptAll(first).count()]


def measure_history(table, usable, previous, contract):
    """Every regression rule now and in the last version; None for a rule that cannot run."""
    history = []
    for rule in contract["regression"]:
        function, column = re.fullmatch(r"(\w+)\((.+)\)", rule["output"]).groups()
        if column == "*":
            history.append([total(table, function, None), total(previous, function, None)])
        elif column in usable and column in previous.columns:
            now = total(table, function, usable[column])
            history.append([now, total(previous, function, column)])
        else:
            history.append(None)
    return history


def measure_totals(table, usable, inputs, contract):
    """Both sides of every reconciliation rule as text; None for a rule that cannot run."""
    totals = []
    for rule in contract["reconciliation"]:
        function, column = re.fullmatch(r"(\w+)\((.+)\)", rule["output"]).groups()
        if column != "*" and column not in usable:
            totals.append(None)
            continue
        output = total(table, function, None if column == "*" else usable[column])
        function, dataset, column = re.fullmatch(r"(\w+)\((\w+)\.(.+)\)", rule["source"]).groups()
        source = total(inputs[dataset], function, None if column == "*" else column)
        totals.append([output, source])
    return totals


def find_pii(table, names, inputs, pii):
    """Which output columns contain values of which PII columns. ``names`` are for the report."""
    from pyspark.sql import functions as F

    def letters_and_digits(col):
        return F.regexp_replace(F.lower(col.cast("string")), r"[^\p{L}\p{N}]", "")

    values = [
        inputs[dataset].select(
            F.lit(f"{dataset}.{column}").alias("source"),
            letters_and_digits(F.col(column)).alias("value"),
        )
        for dataset, columns in pii.items()
        for column in columns
    ]
    cells = []
    for i, field in enumerate(table.schema.fields):
        kind, col = field.dataType.typeName(), F.col(field.name)
        # A date or a flag identifies nobody, and equal ones are common.
        if kind in ("date", "timestamp", "timestamp_ntz", "boolean"):
            continue
        number = kind in ("byte", "short", "integer", "long", "float", "double", "decimal")
        if number:  # 15550101, 15550101.00 and 1.5550101E7 are the same phone number
            text = F.regexp_replace(col.try_cast("decimal(38,6)").cast("string"), r"\.0+$", "")
        else:
            text = letters_and_digits(col)
        cells.append(
            table.select(
                F.lit(i).alias("position"), F.lit(number).alias("number"), text.alias("text")
            )
        )
    if not values or not cells:
        return []
    known = reduce(lambda a, b: a.union(b), values).filter("value != ''").distinct()
    seen = reduce(lambda a, b: a.union(b), cells).filter("text != ''").distinct()
    value, text = F.col("value"), F.col("text")
    digits = F.regexp_replace(value, "^0+", "")
    same_number = value.rlike(f"^[0-9]{{{MIN_NUMBER_DIGITS},}}$") & (text == digits)
    same_text = (text == value) | ((F.length(value) >= MIN_PARTIAL_CHARS) & F.contains(text, value))
    match = F.when(F.col("number"), same_number).otherwise(same_text)
    found = seen.join(F.broadcast(known), match).select("position", "source").distinct()
    rows = sorted((row.position, row.source) for row in found.collect())
    return [[names[i][:MAX_NAME_CHARS], source] for i, source in rows[:MAX_COLUMNS]]


def main() -> None:
    job = json.loads(JOB.read_text(encoding="utf-8"))
    if job["mode"] == "profile":
        run_profile(job)
        return
    if job["mode"] == "import":
        run_import(job)
        return
    if job["mode"] == "measure":
        run_measure(job)
        return
    # A syntax error should not cost a Spark start. The import has to wait for Spark:
    # a decorator such as @udf("string") needs a session.
    compile(PIPELINE.read_bytes(), str(PIPELINE), "exec")
    if job["mode"] == "tests":
        run_tests(job)
    else:
        run_transform(job)


if __name__ == "__main__":
    # One stream, or Docker may deliver an error before the output that led to it.
    os.dup2(1, 2)
    try:
        main()
    except Exception as e:
        traceback.print_exc()
        ERROR.write_text(json.dumps(describe(e)), encoding="utf-8")
        sys.exit(1)
