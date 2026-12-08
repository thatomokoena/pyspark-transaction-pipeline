# Pinned to bookworm: the unpinned `slim` tag moved to trixie, which no longer ships openjdk-17.
# JAVA_HOME is intentionally not set: its path is architecture-specific (amd64 vs arm64) and `java`
# is on PATH, which is all Spark needs.
FROM python:3.11-slim-bookworm

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src

RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless make procps \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY pyproject.toml README.md ./
# Install dependencies against a placeholder package first so this heavy layer (pyspark is ~300MB) is
# cached and only re-runs when pyproject.toml changes, not on every source edit.
RUN mkdir -p src/shared src/pipelines/transactions && touch src/shared/__init__.py src/pipelines/__init__.py src/pipelines/transactions/__init__.py \
    && pip install --no-cache-dir -e ".[dev]"
COPY src ./src
COPY scripts ./scripts
COPY config ./config
COPY contracts ./contracts
COPY tests ./tests

CMD ["python", "-m", "pipelines.transactions.main"]
