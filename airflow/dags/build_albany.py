"""Сборка аналитического слоя после появления обоих объектов одной даты."""

import pendulum

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor

with DAG(
    "build_albany",
    start_date=pendulum.datetime(2026, 6, 16, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["Albany"],
) as dag:
    build = BashOperator(
        task_id="dbt_build",
        bash_command="""
        set -eu
        work=$(mktemp -d)
        trap 'rm -rf "$work"' EXIT
        cd "$work"
        for item in models macros tests dbt_project.yml; do
            cp -R "$PROJECT_ROOT/dbt/$item" .
        done
        cp "$PROJECT_ROOT/dbt/profiles.yml.example" profiles.yml
        dbt build --profiles-dir . --vars 'source_ingested_on: "{{ ds }}"'
    """,
    )
    for task, filename in [
        ("wait_listings", "listings.csv.gz"),
        ("wait_wards", "neighbourhoods.csv"),
    ]:
        (
            S3KeySensor(
                task_id=task,
                bucket_name="raw",
                aws_conn_id="s3_conn",
                bucket_key="inside-airbnb-albany/ingested_on={{ ds }}/" + filename,
                poke_interval=30,
                timeout=600,
                mode="reschedule",
            )
            >> build
        )
