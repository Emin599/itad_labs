# От источников к метрикам

В [sources.yml](sources.yml) объявлены два внешних CSV в raw. Параметр source_ingested_on задаёт логическую дату. Представления normalized и wards приводят типы и очищают справочник. classified собирает коды и причины нарушений.

[Макрос путей](../macros/external_location.sql) выделяет dbt собственный префикс, чтобы при сверке не затереть результаты ноутбуков.

| Слой | Префикс S3 | Файлы Parquet |
|---|---|---|
| staging | `s3://staging/inside-airbnb-albany/dbt/source_ingested_on=2026-12-17/` | staging, quarantine |
| mart | `s3://mart/inside-airbnb-albany/dbt/source_ingested_on=2026-12-17/` | offers, totals, by_type, by_ward, points |

Пять встроенных тестов в schema.yml проверяют идентификаторы и названия районов. Три [SQL-теста](../tests) проверяют баланс, допустимость значений и согласование группировок.
