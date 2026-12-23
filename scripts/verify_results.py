"""Сверка результатов автоматизации с Parquet ноутбуков для одной даты."""

import argparse
from datetime import date
from decimal import ROUND_HALF_UP, Decimal
from statistics import median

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
              round(median(price_usd::decimal(14,3)), 2) as median_usd,
              median(available_days) as median_days"""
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


# Независимый расчёт по исходному CSV. Не используем выражения медианы DuckDB.
source = f"s3://raw/inside-airbnb-albany/ingested_on={day}/listings.csv.gz"
rows = db.execute(f"""
    select neighbourhood_cleansed, room_type, price, availability_365
    from read_csv_auto('{source}', all_varchar=true, hive_partitioning=false)
""").fetchall()
for model, indices in [("totals", ()), ("by_type", (1,)), ("by_ward", (0, 1))]:
    groups = {}
    for item in rows:
        key = tuple(item[i].strip() for i in indices)
        groups.setdefault(key, []).append(item)
    result = db.execute(f"select * from {parquet('mart', model, True)}").fetchall()
    if len(groups) != len(result):
        raise ValueError(f"{model}: число групп не совпадает с исходным снимком")
    for record in result:
        key = record[: len(indices)]
        values = groups.pop(key)
        prices = [Decimal(r[2].replace("$", "").replace(",", "")) for r in values if r[2]]
        expected_price = (
            median(prices).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP) if prices else None
        )
        days = median([int(r[3]) for r in values])
        expected = (len(values), len(prices), expected_price, days)
        if record[len(indices) : len(indices) + 4] != expected:
            raise ValueError(f"{model} {key}: {record} вместо {expected}")
        if model == "by_type" and abs(record[-1] - 100 * len(values) / len(rows)) > 1e-8:
            raise ValueError(f"Доля {key} отличается от расчёта по CSV")
    print(model, "проверено по CSV:", len(result))

districts = db.execute(f"""
    select least(h.priced, r.priced) as known_prices,
           h.median_usd - r.median_usd as gap
    from {parquet('mart', 'by_ward', True)} h
    join {parquet('mart', 'by_ward', True)} r using (ward)
    where h.room_type = 'Entire home/apt' and r.room_type = 'Private room'
""").fetchall()

for minimum in [5, 10, 15]:
    gaps = [gap for count, gap in districts if count >= minimum]
    higher = sum(gap > 0 for gap in gaps)
    print(f"От {minimum} цен каждого типа: жильё целиком дороже в {higher} из {len(gaps)} районов")
