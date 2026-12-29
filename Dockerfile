# Python 3.15, Java 25 (Temurin JRE), PySpark 4.3.x from uv.lock. Non-root, and no network
# needed at runtime (dependencies are installed at build time). Two images:
#
# sandbox: dependencies only, no project files or data. Runs agent code.
#   docker build --target sandbox -t spark-gate-mcp-sandbox .
#
# default: the project and its tests.
#   docker build -t spark-gate-mcp .
#   docker run --rm --network none spark-gate-mcp

# Pinned by digest; bump tag and digest together, deliberately.
ARG PYTHON_IMAGE=python:3.15.3-slim-trixie@sha256:0f67aa500f18586fe4e9bb124c4431661e28e5254fddab76027fc8b8fc751b8a
ARG JRE_IMAGE=eclipse-temurin:25-jre-noble@sha256:e1f573688f5faf6da5726c0edc3a52bfd8b160f512532ba3aa5a37a79d5c9ffb
ARG UV_IMAGE=ghcr.io/astral-sh/uv:0.14.0@sha256:63f073253f2826c7776cfd6072c08003422c4ada0ed87c7edc734ad2358f2c7f

FROM ${JRE_IMAGE} AS jre
FROM ${UV_IMAGE} AS uv

FROM ${PYTHON_IMAGE} AS deps

ENV JAVA_HOME=/opt/java/openjdk
COPY --from=jre /opt/java/openjdk ${JAVA_HOME}
COPY --from=uv /uv /usr/local/bin/uv

ENV PATH="/app/.venv/bin:${JAVA_HOME}/bin:${PATH}" \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_NO_CACHE=1 \
    PYSPARK_PYTHON=python \
    SPARK_LOCAL_IP=127.0.0.1 \
    SPARK_GATE_MCP_REQUIRE_SPARK=1

WORKDIR /app

# Dependencies first, so code changes do not reinstall Spark.
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --locked --no-install-project \
    && java -version
RUN useradd --create-home --uid 10001 --shell /usr/sbin/nologin app

FROM deps AS sandbox
USER app

# Only `spark-gate-mcp import` uses this one. It never runs agent code.
FROM sandbox AS postgres
ADD --chmod=0644 --checksum=sha256:9776fca62dfc84f312d5c1aff9791f6f3cf56d518a8eca4a3a8dca7a95ef8881 \
    https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.15/postgresql-42.7.15.jar \
    /opt/postgresql.jar

FROM deps
COPY src ./src
COPY tests ./tests
# Catalog, contracts and synthetic data are resolved from REPO_ROOT (/app).
COPY catalog ./catalog
COPY contracts ./contracts
COPY data ./data
COPY scripts ./scripts
COPY evals ./evals
COPY .claude/skills ./.claude/skills
RUN uv sync --locked
USER app

CMD ["pytest", "-p", "no:cacheprovider"]
