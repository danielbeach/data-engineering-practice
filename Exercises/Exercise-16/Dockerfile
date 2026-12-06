FROM python:3.12-slim

WORKDIR /app
COPY . /app

RUN python3 -m pip install --no-cache-dir -r requirements.txt && \
    python3 -c "import duckdb; duckdb.sql('INSTALL iceberg')"

ENV POLARS_ICEBERG_PLANNER=pyiceberg
