# ЛР6. От медианы до исходного объявления

## Контекст анализа

### Вопрос

Как различаются количество объявлений, медианная цена и доступность краткосрочного жилья между районами Albany и типами размещения?

### Выбранное значение метрики

Для жилья целиком медиана цены за ночь в Albany составляет **166 USD**. В снимке 16.06.2026 к этому типу относятся 345 объявлений, цену указали в 322 из них.

### Проверка медианы по двум центральным ценам

В ячейке In [5] [ноутбука ЛР5](../notebooks/calculate_metrics.ipynb#Тип-размещения) для `Entire home/apt` указаны 345 объявлений, 322 известные цены и медиана 166,00 USD. Отсортируем 322 цены по возрастанию. При одинаковых ценах упорядочим объявления по идентификатору, чтобы повторный запрос показал те же строки.

| Позиция | listing_id | Район | Цена за ночь, USD |
|---:|---|---|---:|
| 161 | `45074220` | SECOND WARD | 166,00 |
| 162 | `1649283129233038869` | SIXTH WARD | 166,00 |

Медиана равна (166,00 + 166,00) / 2 = **166,00 USD**. Обе позиции совпали при независимой сортировке резервного CSV и при запросе к витрине в SeaweedFS.

Для повторной проверки выполните запрос после загрузки витрины в таблицу `offers` в ноутбуке ЛР5.

```sql
WITH ranked AS (
    SELECT ROW_NUMBER() OVER (ORDER BY price_usd, listing_id) AS position,
           listing_id, ward, price_usd
    FROM offers
    WHERE room_type = 'Entire home/apt' AND price_usd IS NOT NULL
)
SELECT position, listing_id, ward, price_usd
FROM ranked
WHERE position IN (161, 162)
ORDER BY position;
```

### Исходные данные

Airflow получает [объявления](https://data.insideairbnb.com/united-states/ny/albany/2026-06-16/data/listings.csv.gz) и [районы](https://data.insideairbnb.com/united-states/ny/albany/2026-06-16/visualisations/neighbourhoods.csv) по HTTPS. S3Hook сохраняет исходные байты в раздел логической даты загрузки.

- `s3://raw/inside-airbnb-albany/ingested_on=2026-12-17/listings.csv.gz`
- `s3://raw/inside-airbnb-albany/ingested_on=2026-12-17/neighbourhoods.csv`

## Схема происхождения данных

```mermaid
flowchart TD
    source["Inside Airbnb"] -->|HTTP → S3| raw["raw / listings.csv.gz · 490 объявлений"]
    source -->|HTTP → S3| lookup["raw / neighbourhoods.csv · 16 строк"]
    lookup -->|Удаляем пустую строку| wards["Справочник · 15 районов"]
    raw -->|Приводим типы и проверяем поля| quality{"Есть критические нарушения?"}
    wards -->|Проверяем район по ward| quality
    quality -->|Да| quarantine["staging / quarantine.parquet · 0 строк"]
    quality -->|Нет| staging["staging / staging.parquet · 490 строк"]
    staging -->|LEFT JOIN по ward, offer_count = 1| mart["mart / offers.parquet · 490 строк"]
    wards -->|Ключ справочника ward| mart
    mart -->|Читаем Parquet| offers["Временная таблица offers"]
    offers -->|Общий итог| totals["totals · 1 строка"]
    offers -->|По типу жилья| by_type["by_type · 4 строки"]
    offers -->|По району и типу| by_ward["by_ward · 32 строки"]
    offers -->|Объявления с известной ценой| points["points · 458 строк"]
```

| Этап | Где смотреть | Что проверено |
|---|---|---|
| Загрузка | [DAG ingest_raw](../airflow/dags/ingest_raw.py) и [проверка raw](../scripts/read_raw.py) | Из raw читаются 490 объявлений и 16 строк справочника. |
| Подготовка | [ЛР3, «Разделение записей»](../notebooks/profile_quality.ipynb#Разделение-записей) | После проверок 490 объявлений остались в staging, карантин пуст. У 32 объявлений установлен флаг `missing_price`. |
| Сборка витрины | [ЛР4, «Сборка»](../notebooks/build_mart.ipynb#Сборка) и [проверки витрины](../notebooks/build_mart.ipynb#Проверки-сохранённой-витрины) | У справочника 15 уникальных ключей. После соединения по `ward` сохранились все 490 объявлений, у каждого найден район. |
| Метрики | [ЛР5, «Контроль итогов»](../notebooks/calculate_metrics.ipynb#Контроль-итогов) | Временные таблицы DuckDB создаются в ноутбуке. В обеих группировках в сумме 490 объявлений и 458 известных цен. |

## Маршрут данных для выбранного значения

1. **CSV и raw.** В `listings.csv.gz` у объявления `45074220` район SECOND WARD, у `1649283129233038869` — SIXTH WARD. У обоих в исходном поле `price` записано `$166.00`, а `room_type` равен `Entire home/apt`. В raw сохранились те же значения.
2. **Staging.** При [подготовке данных](../notebooks/profile_quality.ipynb) `id` становится целочисленным `listing_id`. Из `price` удаляются знак доллара и разделители тысяч. Обе цены становятся `price_usd = 166.00` с типом `DECIMAL(12,2)`. Обе записи проходят проверки, у каждой `missing_price = false`.
3. **Витрина.** При [сборке offers](../notebooks/build_mart.ipynb) `LEFT JOIN` по `ward` подтверждает район по справочнику. Идентификаторы, тип жилья и цены сохраняются в `s3://mart/inside-airbnb-albany/source_ingested_on=2026-12-17/offers.parquet`.
4. **Метрика.** В [ноутбуке ЛР5](../notebooks/calculate_metrics.ipynb#Тип-размещения) запрос группирует `offers` по `room_type`. Строка `by_type` для `Entire home/apt` включает 345 объявлений. При вычислении медианы 23 пустые цены пропускаются. У двух записей на центральных позициях 161 и 162 цена одинакова, поэтому `median_usd` равна 166,00 USD. SQL приводит цены к `DECIMAL(14,3)` до расчёта медианы и округляет итог до центов.

### Словарь ключевых полей

| Поле витрины | Тип и единица | Путь от raw через staging | Роль |
|---|---|---|---|
| listing_id | BIGINT, идентификатор | id → число → перенос | Одно объявление учитывается раз |
| room_type | VARCHAR, категория | room_type → проверка категории → перенос | Группировка по типу |
| price_usd | DECIMAL(12,2), USD за ночь | price → удаление $ и запятых, приведение типа → перенос | Значение для медианы |
| missing_price | BOOLEAN, признак | price → проверка NULL → перенос | Отбор индивидуальных цен в points |
| available_days | INTEGER, дни (0–365) | availability_365 → проверка целого числа и диапазона → перенос | Медиана доступности в ЛР5 |
| offer_count | INTEGER, объявление | Из staging берём одну строку на объявление. В offers задаём 1 для каждой строки | Сумма даёт число объявлений и используется для расчёта доли |

[Все поля](mart.md) · [Определения метрик](metrics.md) · [Проверки качества](data_quality_report.md)

## Влияние исключения объявлений без цены

Что изменится, если отправлять объявления без цены в карантин? В ЛР3 это затронет правило `missing_price`. Из `staging` и витрины `offers` уйдут 32 объявления, и столько же добавится в карантин. В `totals`, `by_type` и `by_ward` изменятся итоги для групп, где есть такие записи.

| Показатель | До | После |
|---|---:|---:|
| Объявлений в Albany | 490 | 458 |
| Объявлений с жильём целиком | 345 | 322 |
| Доля жилья целиком | 70,41% (345 из 490) | 70,31% (322 из 458) |
| Медиана доступности по городу, дней | 284,5 | 298 |
| Медиана доступности жилья целиком, дней | 305 | 310 |
| Медиана цены жилья целиком, USD за ночь | 166,00 | 166,00 |

Из 32 объявлений без цены 23 относятся к жилью целиком. Из-за фильтра состав предложений меняется, поэтому медиана доступности растёт. Состав `points` и медиана цены остаются прежними: в расчёт цены уже входят только известные значения. Для анализа количества и доступности оставляем объявления без цены в витрине с флагом.

Запрос для проверки выполняется в ноутбуке ЛР5 после создания таблицы `offers`.

```sql
WITH scenarios AS (
    SELECT 'До' AS scenario, room_type, price_usd, available_days
    FROM offers
    UNION ALL
    SELECT 'После', room_type, price_usd, available_days
    FROM offers
    WHERE price_usd IS NOT NULL
)
SELECT scenario,
       COUNT(*) AS listings,
       COUNT(*) FILTER (WHERE room_type = 'Entire home/apt') AS entire_homes,
       ROUND(100.0 * entire_homes / listings, 2) AS share_pct,
       MEDIAN(available_days) AS city_days,
       MEDIAN(available_days) FILTER (WHERE room_type = 'Entire home/apt') AS home_days,
       ROUND(MEDIAN(price_usd::DECIMAL(14,3))
             FILTER (WHERE room_type = 'Entire home/apt'), 2) AS home_price
FROM scenarios
GROUP BY scenario
ORDER BY scenario;
```
