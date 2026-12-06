FROM python:3.12-slim

WORKDIR /app
COPY . /app

RUN python3 -m pip install --no-cache-dir -r requirements.txt

ENV POLARS_ICEBERG_PLANNER=pyiceberg
