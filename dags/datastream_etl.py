"""DataStream ETL pipeline.

Extract JSON from a public API -> clean with Pandas -> land raw CSV in GCS ->
load the structured result into BigQuery. Targets are read from environment
variables injected by the VM startup script.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

import pandas as pd
import requests
from airflow.decorators import dag, task

GCP_PROJECT = os.environ.get("GCP_PROJECT", "")
RAW_BUCKET = os.environ.get("GCS_RAW_BUCKET", "")
BQ_DATASET = os.environ.get("BQ_DATASET", "production_analytics")
BQ_TABLE = "api_posts"
SOURCE_URL = "https://jsonplaceholder.typicode.com/posts"

default_args = {
    "owner": "datastream",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}


@dag(
    dag_id="datastream_etl",
    description="Public API -> Pandas -> GCS -> BigQuery",
    schedule="@hourly",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["datastream", "etl"],
)
def datastream_etl():
    @task()
    def extract() -> list[dict]:
        response = requests.get(SOURCE_URL, timeout=30)
        response.raise_for_status()
        return response.json()

    @task()
    def transform(records: list[dict]) -> str:
        df = pd.DataFrame(records)
        # Basic cleaning: drop nulls, trim text, add load timestamp.
        df = df.dropna(subset=["id"])
        df["title"] = df["title"].astype(str).str.strip()
        df["body"] = df["body"].astype(str).str.strip()
        df["title_length"] = df["title"].str.len()
        df["ingested_at"] = datetime.utcnow().isoformat()
        return df.to_csv(index=False)

    @task()
    def load_to_gcs(csv_data: str) -> str:
        from google.cloud import storage

        object_name = f"raw/posts/{datetime.utcnow():%Y/%m/%d/%H%M%S}.csv"
        client = storage.Client(project=GCP_PROJECT or None)
        bucket = client.bucket(RAW_BUCKET)
        bucket.blob(object_name).upload_from_string(csv_data, content_type="text/csv")
        return f"gs://{RAW_BUCKET}/{object_name}"

    @task()
    def load_to_bigquery(gcs_uri: str) -> None:
        from google.cloud import bigquery

        client = bigquery.Client(project=GCP_PROJECT or None)
        table_id = f"{client.project}.{BQ_DATASET}.{BQ_TABLE}"
        job_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.CSV,
            skip_leading_rows=1,
            autodetect=True,
            write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        )
        load_job = client.load_table_from_uri(gcs_uri, table_id, job_config=job_config)
        load_job.result()  # Wait for completion; raises on failure.

    raw = extract()
    cleaned = transform(raw)
    gcs_uri = load_to_gcs(cleaned)
    load_to_bigquery(gcs_uri)


datastream_etl()
