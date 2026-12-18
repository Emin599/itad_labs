"""Побайтная проверка исходных файлов, снимков Git и объектов raw."""

import argparse
import hashlib
import os
from datetime import date
from pathlib import Path

import boto3
import requests


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", type=date.fromisoformat, default="2026-12-17")
    parser.add_argument("--http", action="store_true", help="Дополнительно сверить ответ издателя")
    args = parser.parse_args()
    client = boto3.client(
        "s3",
        endpoint_url="http://" + os.environ["S3_ENDPOINT"],
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        region_name="us-east-1",
    )
    prefix = f"inside-airbnb-albany/ingested_on={args.date}/"
    base = "https://data.insideairbnb.com/united-states/ny/albany/2026-06-16"
    sources = {"listings.csv.gz": "data", "neighbourhoods.csv": "visualisations"}
    listing = client.list_objects_v2(Bucket="raw", Prefix=prefix)
    keys = {obj["Key"] for obj in listing.get("Contents", []) if not obj["Key"].endswith("/")}
    if keys != {prefix + name for name in sources}:
        raise ValueError(f"Неожиданный состав раздела: {keys}")
    for name, folder in sources.items():
        local = (Path(__file__).resolve().parents[1] / "data" / "source" / name).read_bytes()
        obj = client.get_object(Bucket="raw", Key=prefix + name)
        with obj["Body"] as stream:
            if stream.read() != local:
                raise ValueError(f"{name}: raw отличается от резервного файла")
        if args.http:
            response = requests.get(
                f"{base}/{folder}/{name}", timeout=(10, 90), headers={"Accept-Encoding": "identity"}
            )
            response.raise_for_status()
            if response.content != local:
                raise ValueError(f"{name}: публикация издателя отличается от снимка")
        print(name, len(local), obj["LastModified"], hashlib.sha256(local).hexdigest(), "OK")


if __name__ == "__main__":
    main()
