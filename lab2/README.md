# Лабораторная работа № 2 — Inside Airbnb Albany

Проект Мирзабекова Эмина и Литвина Дмитрия продолжает [Project Brief](docs/project_brief.md) из ЛР № 1. Два исходных файла снимка Albany от 16 июня 2026 года сохранены в `data/source/` без преобразований. Обычный запуск DAG скачивает их напрямую с Inside Airbnb; копии в Git служат ручным резервным снимком.

## Источники и raw-объекты

- [`listings.csv.gz`](https://data.insideairbnb.com/united-states/ny/albany/2026-06-16/data/listings.csv.gz) → `s3://raw/inside-airbnb-albany/ingested_on=<дата>/listings.csv.gz`
- [`neighbourhoods.csv`](https://data.insideairbnb.com/united-states/ny/albany/2026-06-16/visualisations/neighbourhoods.csv) → `s3://raw/inside-airbnb-albany/ingested_on=<дата>/neighbourhoods.csv`

`ingested_on` — логическая дата запуска Airflow (`{{ ds }}`). Архив gzip остаётся архивом: распаковка и очистка данных относятся к следующим лабораторным работам. Если объект уже существует, DAG пропускает его и не меняет байты.

## Запуск

Требуются Docker Compose, Python 3.12 и uv. Из корня проекта:

```powershell
Copy-Item .env.example .env
uv sync --locked
docker compose up --build -d
```

Откройте Airflow на <http://localhost:8081/> (логин и пароль в `.env`), затем включите и запустите `ingest_raw`. DAG сначала ждёт основной HTTP-файл до 600 секунд с интервалом 60 секунд, затем последовательно загружает оба файла. Объекты доступны в интерфейсе SeaweedFS: <http://localhost:8888/buckets/>.

Для проверки через DuckDB подставьте логическую дату запуска, показанную в Airflow:

```powershell
uv run --env-file .env python scripts/read_raw.py --path "s3://raw/inside-airbnb-albany/ingested_on=YYYY-MM-DD/listings.csv.gz"
uv run --env-file .env python scripts/read_raw.py --path "s3://raw/inside-airbnb-albany/ingested_on=YYYY-MM-DD/neighbourhoods.csv"
```

Повторно запустите DAG за ту же логическую дату и проверьте, что задачи успешны, а объекты не перезаписаны. Для отчёта приложите скриншоты графа Airflow и пути объекта в бакете `raw`.

Если исходный сайт станет недоступен, замените `SOURCE_BASE`, `LISTINGS_URL` и `NEIGHBOURHOODS_URL` в `airflow/dags/ingest_raw.py` на raw-адреса файлов в GitHub, закреплённые за конкретным commit SHA; поменяйте host в `AIRFLOW_CONN_SOURCE_HTTP_CONN` и пересоздайте сервисы Airflow. Резервный снимок не используется автоматически.
