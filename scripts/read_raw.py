"""Чтение файлов Albany непосредственно из бакета raw."""

import argparse
import os
from datetime import date

import duckdb


def connect():
    db = duckdb.connect()
    db.execute("INSTALL httpfs")
    db.execute("LOAD httpfs")
    db.execute("SET s3_url_style='path'; SET s3_use_ssl=false")
    for option in ("endpoint", "access_key_id", "secret_access_key"):
        env = {
            "endpoint": "S3_ENDPOINT",
            "access_key_id": "S3_ACCESS_KEY",
            "secret_access_key": "S3_SECRET_KEY",
        }[option]
        db.execute(f"SET s3_{option} = ?", [os.environ[env]])
    return db


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", type=date.fromisoformat, default="2026-12-17")
    prefix = f"s3://raw/inside-airbnb-albany/ingested_on={parser.parse_args().date}"
    db = connect()
    for filename, fields in [
        ("listings.csv.gz", "id, neighbourhood_cleansed, room_type, price"),
        ("neighbourhoods.csv", "neighbourhood"),
    ]:
        print(prefix, filename)
        db.sql(
            f"SELECT {fields}, count(*) over() AS rows_total "
            f"FROM read_csv_auto('{prefix}/{filename}', all_varchar=true, "
            "hive_partitioning=false) LIMIT 4"
        ).show()
