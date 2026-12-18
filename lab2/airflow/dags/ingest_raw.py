"""ЛР2: исходные файлы Albany без преобразований в raw SeaweedFS."""

from __future__ import annotations

from urllib.parse import urlparse

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.http.sensors.http import HttpSensor
from pendulum import datetime

SOURCE_BASE = "https://data.insideairbnb.com"
LISTINGS_URL = (
    SOURCE_BASE + "/united-states/ny/albany/2026-06-16/data/listings.csv.gz"
)
NEIGHBOURHOODS_URL = (
    SOURCE_BASE
    + "/united-states/ny/albany/2026-06-16/visualisations/neighbourhoods.csv"
)
DATASET_SLUG = "inside-airbnb-albany"
RAW_BUCKET = "raw"
HTTP_CONN_ID = "source_http_conn"
S3_CONN_ID = "s3_conn"


def load_to_raw(
    source_url: str,
    filename: str,
    dataset_slug: str,
    s3_conn_id: str,
    http_conn_id: str,
    bucket_name: str,
    ingested_on: str,
) -> None:
    """Сохраняет байты HTTP-ответа; существующий объект не трогает."""
    parsed = urlparse(source_url)
    if parsed.scheme not in {"http", "https"} or parsed.netloc != urlparse(SOURCE_BASE).netloc:
        raise AirflowFailException(f"Некорректный URL источника: {source_url}")
    endpoint = parsed.path
    if parsed.query:
        endpoint += f"?{parsed.query}"

    s3 = S3Hook(aws_conn_id=s3_conn_id)
    if not s3.check_for_bucket(bucket_name=bucket_name):
        raise AirflowFailException(
            f"Бакет {bucket_name!r} недоступен. Выполните docker compose up -d."
        )

    object_key = f"{dataset_slug}/ingested_on={ingested_on}/{filename}"
    uri = f"s3://{bucket_name}/{object_key}"
    if s3.check_for_key(key=object_key, bucket_name=bucket_name):
        print(f"Объект уже есть, пропуск: {uri}")
        return

    http = HttpHook(method="GET", http_conn_id=http_conn_id)
    response = http.run(endpoint=endpoint)
    response.raise_for_status()
    payload = response.content
    s3.load_bytes(
        bytes_data=payload,
        key=object_key,
        bucket_name=bucket_name,
        replace=False,
    )
    print(f"Сохранено {len(payload)} байт: {uri}")


with DAG(
    dag_id="ingest_raw",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["lab-02", "albany", "raw"],
) as dag:
    wait_for_primary_source = HttpSensor(
        task_id="wait_for_primary_source",
        http_conn_id=HTTP_CONN_ID,
        endpoint=urlparse(LISTINGS_URL).path,
        method="GET",
        poke_interval=60,
        timeout=600,
        mode="poke",
    )

    load_to_raw_task = PythonOperator(
        task_id="load_to_raw",
        python_callable=load_to_raw,
        op_kwargs={
            "source_url": LISTINGS_URL,
            "filename": "listings.csv.gz",
            "dataset_slug": DATASET_SLUG,
            "s3_conn_id": S3_CONN_ID,
            "http_conn_id": HTTP_CONN_ID,
            "bucket_name": RAW_BUCKET,
            "ingested_on": "{{ ds }}",
        },
    )

    load_neighbourhoods_task = PythonOperator(
        task_id="load_neighbourhoods_to_raw",
        python_callable=load_to_raw,
        op_kwargs={
            "source_url": NEIGHBOURHOODS_URL,
            "filename": "neighbourhoods.csv",
            "dataset_slug": DATASET_SLUG,
            "s3_conn_id": S3_CONN_ID,
            "http_conn_id": HTTP_CONN_ID,
            "bucket_name": RAW_BUCKET,
            "ingested_on": "{{ ds }}",
        },
    )

    wait_for_primary_source >> load_to_raw_task >> load_neighbourhoods_task
