# Резервный снимок Albany

Источник — [Inside Airbnb](https://insideairbnb.com/get-the-data/), выпуск 16 июня 2026 года, [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). В этой папке сохранены исходные байты. Аналитические преобразования выполняются при подготовке staging.

| Файл | Байт | SHA-256 |
|---|---:|---|
| [Объявления](https://data.insideairbnb.com/united-states/ny/albany/2026-06-16/data/listings.csv.gz) | 258357 | `a39438e7dc72e9ace8742f3479f80342db36ac07d437116f368173d75144d901` |
| [Справочник](https://data.insideairbnb.com/united-states/ny/albany/2026-06-16/visualisations/neighbourhoods.csv) | 240 | `083fbf0b5b92f3c639ac12b3dbcbb26783ca32874d5e32e53053646cd054fd6e` |

Для сверки с объектами raw и ответами издателя выполните из корня проекта `uv run --env-file .env python scripts/verify_source.py --http`. Проверка не перезаписывает данные.
