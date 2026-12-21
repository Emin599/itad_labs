"""Один запуск соответствует одному снимку обоих файлов Albany."""

from urllib.parse import urlsplit

import pendulum
import requests

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.http.sensors.http import HttpSensor

SOURCE_URL = "https://data.insideairbnb.com/united-states/ny/albany/2026-06-16/data/listings.csv.gz"
LOOKUP_URL = SOURCE_URL.rsplit("/data/", 1)[0] + "/visualisations/neighbourhoods.csv"


def upload(url, filename, dataset_slug, s3_conn_id, ds, **context):
    store = S3Hook(aws_conn_id=s3_conn_id)
    if not store.check_for_bucket("raw"):
        raise RuntimeError("Бакет raw недоступен. Выполните docker compose up -d")
    key = f"{dataset_slug}/ingested_on={ds}/{filename}"
    if store.check_for_key(key, bucket_name="raw"):
        print(f"Пропуск существующего объекта s3://raw/{key}")
        return
    with requests.get(url, headers={"Accept-Encoding": "identity"}, timeout=(15, 90)) as response:
        response.raise_for_status()
        payload = response.content
    if not payload or (filename.endswith(".gz") and not payload.startswith(bytes([31, 139]))):
        raise ValueError(f"Некорректный ответ для {filename}")
    store.load_bytes(payload, key=key, bucket_name="raw", replace=False)
    print(f"s3://raw/{key}: {len(payload)} bytes")


with DAG(
    "ingest_raw",
    start_date=pendulum.datetime(2026, 6, 16, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["Albany"],
) as dag:
    wait = HttpSensor(
        task_id="wait_for_primary_source",
        http_conn_id="source_http_conn",
        endpoint=urlsplit(SOURCE_URL).path,
        method="HEAD",
        poke_interval=60,
        timeout=600,
        extra_options={"timeout": 30},
    )
    for name, location in [("load_to_raw", SOURCE_URL), ("load_neighbourhoods", LOOKUP_URL)]:
        wait >> PythonOperator(
            task_id=name,
            python_callable=upload,
            op_kwargs={
                "url": location,
                "filename": location.split("/")[-1],
                "dataset_slug": "inside-airbnb-albany",
                "s3_conn_id": "s3_conn",
            },
        )
