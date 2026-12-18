"""Чтение CSV или CSV.gz непосредственно из SeaweedFS средствами DuckDB."""

from __future__ import annotations

import argparse
import os
import sys
from urllib.parse import urlparse

import duckdb


def sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def main() -> None:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    parser = argparse.ArgumentParser(description="Первые строки raw-файла в SeaweedFS")
    parser.add_argument("--path", required=True, help="s3://raw/.../listings.csv.gz")
    args = parser.parse_args()
    if not args.path.startswith("s3://raw/"):
        parser.error("Ожидается путь s3://raw/...")

    endpoint = os.environ.get("S3_ENDPOINT", "localhost:8333")
    parsed = urlparse(endpoint if "://" in endpoint else f"http://{endpoint}")
    con = duckdb.connect()
    try:
        con.execute("INSTALL httpfs")
        con.execute("LOAD httpfs")
        con.execute("SET s3_region='us-east-1'")
        con.execute(f"SET s3_endpoint={sql_literal(parsed.netloc)}")
        con.execute(f"SET s3_access_key_id={sql_literal(os.environ['S3_ACCESS_KEY'])}")
        con.execute(f"SET s3_secret_access_key={sql_literal(os.environ['S3_SECRET_KEY'])}")
        con.execute("SET s3_url_style='path'")
        con.execute("SET s3_use_ssl=false")
        result = con.execute("SELECT * FROM read_csv_auto(?) LIMIT 5", [args.path])
        print("Столбцы:", [item[0] for item in result.description])
        print("Первые 5 строк:")
        for row in result.fetchall():
            print(row)
    finally:
        con.close()


if __name__ == "__main__":
    main()
