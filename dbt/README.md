# Автоматическая сборка Albany

Профиль DuckDB использует память процесса. Для работы на хосте скопируйте profiles.yml.example в profiles.yml и загрузите переменные окружения из .env. В Airflow профиль копируется в рабочий каталог каждой сборки, настройки берутся из Compose. Оба режима обращаются к одному SeaweedFS.

Полная сборка из корня проекта после загрузки raw за 17.12.2026:

```powershell
uv run --env-file .env dbt build --project-dir dbt --profiles-dir dbt
uv run --env-file .env dbt docs generate --project-dir dbt --profiles-dir dbt
uv run --env-file .env dbt docs serve --project-dir dbt --profiles-dir dbt --port 8081 --no-browser
```

[Документация](http://localhost:8081) открывается после последней команды. Нажмите круглую кнопку в правом нижнем углу для перехода к графу. В DAG переменная source_ingested_on берётся из ds. Для ручной сборки другого раздела укажите `--vars 'source_ingested_on: "2026-12-18"'` в build и docs generate, подставив дату существующего раздела.

[Модели и пути](models/README.md) · [Результаты](../docs/final_report.md)
