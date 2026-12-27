FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    TZ=UTC \
    DBT_PROFILES_DIR=/app \
    DBT_DUCKDB_PATH=/app/warehouse/jaffle_shop.duckdb

WORKDIR /app

# Install dbt 2.0 (includes native DuckDB adapter) + Python DuckDB & pre-install UI extension
COPY requirements.txt .
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r requirements.txt \
    && python -c "import duckdb; duckdb.execute('INSTALL ui')"

# Copy dbt project, scripts, seeds, and raw CSV data
COPY dbt_project.yml profiles.yml ./
COPY macros/ ./macros/
COPY models/ ./models/
COPY seeds/ ./seeds/
COPY snapshots/ ./snapshots/
COPY tests/ ./tests/
COPY scripts/ ./scripts/
COPY data/ ./data/

# Default: run Batch 1 -> Batch 2 -> Incremental-vs-Full-Refresh parity verification
CMD ["python", "scripts/run_pipeline.py"]
