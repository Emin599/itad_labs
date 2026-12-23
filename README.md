# Inside Airbnb · Albany, New York

Как различаются количество объявлений, медианная цена и доступность краткосрочного жилья между районами Albany и типами размещения?

[Постановка задачи](docs/project_brief.md) · [DAG загрузки](airflow/dags/ingest_raw.py) · [Проверка DuckDB](scripts/read_raw.py)

[Итоговый отчёт](docs/final_report.md) · [Проверка качества](docs/data_quality_report.md) · [Витрина](docs/mart.md) · [Метрики](docs/metrics.md) · [Происхождение данных](docs/lineage.md) · [Графики](docs/visual_analysis.md)

## ЛР2. Загрузка снимка от 16 июня 2026 года

Понадобятся Docker Compose и uv. Команды запускаются из корня проекта в PowerShell. При первом запуске подготовьте локальные настройки. Если файл уже есть, сохраните свои ключи и проверьте хост источника.

```powershell
Copy-Item .env.example .env
uv sync --locked
docker compose up --build -d
docker compose ps
docker compose exec airflow-scheduler airflow dags unpause ingest_raw
docker compose exec airflow-scheduler airflow dags trigger -e 2026-12-17T00:00:00+00:00 ingest_raw
```

Дождитесь успешного выполнения в [Airflow](http://localhost:8082). Используйте локальную учётную запись из .env. Порт 8082 оставляет 8081 свободным для dbt. Сенсор HEAD опрашивает издателя раз в минуту до 10 минут. Обе задачи получают файлы по HTTP и пишут исходные байты через S3Hook. Дата раздела задаётся логической датой Airflow, а не датой публикации. [Содержимое raw](http://localhost:8888/buckets/raw/inside-airbnb-albany/ingested_on=2026-12-17/).

```powershell
uv run --env-file .env python scripts/read_raw.py --date 2026-12-17
docker compose exec airflow-scheduler airflow tasks clear -y -s 2026-12-17 -e 2026-12-17 ingest_raw
```

Для проверки совпадения содержимого запустите `uv run --env-file .env python scripts/verify_source.py --http` до и после повтора. Сравните время изменения и SHA-256. Без аргумента `--http` команда проверяет только Git и S3. [Происхождение файлов](data/source/README.md).

При повторе существующие ключи пропускаются. Сверьте размеры, время изменения и результаты чтения после завершения. DuckDB показывает 490 объявлений и 16 строк справочника, включая пустую. Резервные снимки лежат в [data/source](data/source). Если издатель недоступен, вручную задайте оба URL в DAG как `https://raw.githubusercontent.com/Emin599/itad_labs/<SHA>/data/source/<имя файла>`, замените host HTTP-подключения в .env на `https://raw.githubusercontent.com` и пересоздайте сервисы `docker compose up -d --force-recreate airflow-webserver airflow-scheduler`. Автоматической подмены нет.

![Успешное выполнение ingest_raw](reports/screenshots/ingest_raw.png)
![Два объекта в разделе raw](reports/screenshots/raw.png)


## ЛР3–7. Расчёты и визуализации

После загрузки raw выполните [три ноутбука по порядку](notebooks/README.md). В репозитории сохранены выполненные ячейки и [четыре графика](reports/figures).

## ЛР8. Автоматическая обработка

Включите DAG и запустите его за ту же логическую дату. На чистом стенде можно начать с этого шага сразу после отправки команды запуска ingest_raw. Сенсоры подождут появления обоих файлов до десяти минут.

```powershell
docker compose exec airflow-scheduler airflow dags unpause build_albany
docker compose exec airflow-scheduler airflow dags trigger -e 2026-12-17T00:00:00+00:00 build_albany
```

Для повтора существующего запуска используйте `docker compose exec airflow-scheduler airflow tasks clear -y -s 2026-12-17 -e 2026-12-17 build_albany`. [Команды dbt и просмотр графа](dbt/README.md).

## Сверка

После выполнения ноутбуков и успешной сборки запустите `uv run --env-file .env python scripts/verify_results.py --date 2026-12-17`. Ожидается семь строк OK и три результата независимого пересчёта по CSV (1, 4 и 32 группы). Скрипт проверяет содержимое, включая повторяющиеся строки, в обоих направлениях. В конце скрипт выводит сравнение по районам при минимуме в 5, 10 и 15 известных цен каждого типа. Сверьте его с последней ячейкой ноутбука ЛР7.

Остановка с сохранением томов — `docker compose down`.
