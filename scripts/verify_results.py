"""Сверка результатов автоматизации с Parquet ноутбуков для одной даты."""

import argparse
from datetime import date

from read_raw import connect

parser = argparse.ArgumentParser()
parser.add_argument("--date", type=date.fromisoformat, default="2026-12-17")
day = parser.parse_args().date
db = connect()


def parquet(layer, name, automated=False):
    section = "dbt/" if automated else ""
    key = f"inside-airbnb-albany/{section}source_ingested_on={day}/{name}.parquet"
    return f"read_parquet('s3://{layer}/{key}', hive_partitioning=false)"


def compare(layer, name, sql):
    db.execute(f"create or replace temp table expected as {sql}")
    db.execute(f"create or replace temp table actual as select * from {parquet(layer,name,True)}")
    if db.table("actual").columns != db.table("expected").columns:
        raise ValueError(f"{name}: отличаются названия или порядок полей")
    for left, right in [("actual", "expected"), ("expected", "actual")]:
        diff = db.execute(f"select * from {left} except all select * from {right} limit 1")
        if diff.fetchone() is not None:
            raise ValueError(f"{name}: обнаружено расхождение {left} и {right}")
    print(name, db.execute("select count(*) from actual").fetchone()[0], "OK")


for layer, name in [("staging", "staging"), ("staging", "quarantine"), ("mart", "offers")]:
    compare(layer, name, f"select * from {parquet(layer,name)}")
db.execute(f"create temp table offers as select * from {parquet('mart','offers')}")
# В ноутбуке offer_count равен единице. Здесь независимо считаем строки.
measures = """count(*) as n, count(price_usd) as priced,
              median(price_usd) as median_usd, median(available_days) as median_days"""
compare("mart", "totals", f"select {measures} from offers")
compare(
    "mart",
    "by_type",
    f"""
    select room_type, {measures},
           100.0 * count(*) / nullif((select count(*) from offers),0) as share_pct
    from offers group by room_type""",
)
compare("mart", "by_ward", f"select ward, room_type, {measures} from offers group by 1,2")
compare(
    "mart",
    "points",
    """select listing_id, room_type, price_usd, available_days
                            from offers where price_usd is not null""",
)
