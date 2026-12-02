# Sci-Pulse

Платформа данных о научных публикациях и программных проектах физики высоких энергий (ROOT, Rucio, XRootD).
Сервисы на Go собирают статьи (OpenAlex, arXiv) и реестр проектов, события идут через Kafka, Spark кладёт их
в озеро Iceberg (bronze → silver), а витрины для Grafana лежат в ClickHouse. Подробности: ТЗ части 1
(`SciPulse Platform -part1_document.md`), план по волнам (`scipulse_part1_agents_plan.md`), решения в `docs/adr/`.

Состояние: **Волна 1** (контракты, registry + CDC, harvester, bronze/silver/gold v0) собрана и проверена вживую.

## Быстрый старт

Нужен Docker (Docker Desktop на Windows) и около 6 ГБ свободной памяти. `make` не обязателен: все цели
Makefile раскрываются в команды `docker compose`, ниже даны они.

```bash
cp .env.example .env                                   # Windows PowerShell: copy .env.example .env
docker compose --profile core up -d --build --wait     # весь стек ядра (первый запуск долгий)
docker compose --profile core ps                       # все сервисы healthy, init-контейнеры Exited (0)
```

Проекты-образцы (ROOT, Rucio, XRootD) создаёт сид; Python не нужен, он запускается в контейнере:

```bash
docker run --rm --network scipulse_scipulse -v "$PWD/reference:/r:ro" \
  -e SEED_URL=http://registry:8080 -e REGISTRY_API_KEY=scipulse-registry-dev-key-change-me \
  python:3.12-alpine python /r/seed_registry.py
```

Все порты открыты только на `127.0.0.1`; Grafana: <http://127.0.0.1:3000>.

## Как проверить Волну 1

1. **CDC:** `docker compose --profile core exec connect curl -s localhost:8083/connectors/registry-postgres/status` →
   `RUNNING`; после сида `SELECT slug, priority FROM scipulse.v_projects_current` в ClickHouse показывает 3 проекта.
2. **Harvester** по умолчанию работает в `--offline` на фикстурах из `data/cache` (3 записи OpenAlex, 2 arXiv, 11 в `dlq.papers`).
3. **Срез Spark** (из контейнера `spark`, профиль `spark`; ниже `S` = `docker compose --profile core --profile spark run --rm spark /opt/spark/bin/spark-submit --master "local[*]"`):
   `S /opt/spark/jobs/bronze_ingest.py --trigger availableNow`, затем `bronze_to_silver.py`, `enrich_projects.py`,
   `silver_to_gold_trends.py`, `silver_to_gold_impact.py`. Проверка озера: `verify_lake.py` (строки с `VERIFY`).
4. **Витрины:** `scipulse.dm_research_trends` и `scipulse.v_hep_software_impact` в ClickHouse.

## Привязка статей к проектам

Правило описано в [ADR-007](docs/adr/ADR-007-project-attribution-rules.md): сначала ссылка на GitHub-репозиторий проекта,
затем ключевое слово как отдельное слово, общие темы привязку не создают. Значения пересчитываются при каждом запуске.

## Особенности и известные ограничения

- **OpenAlex, бесплатный план.** Сортировка и фильтр по дате обновления доступны только на платном плане (HTTP 403).
  По умолчанию инкремент идёт по дате публикации, `OPENALEX_SORT=updated_date` включает платный режим ([ADR-006](docs/adr/ADR-006-openalex-incremental-cursor.md)).
  Правки уже вышедших статей на бесплатном плане не подтягиваются.
- **Демон harvester** в `core` читает только фикстуры. Живой сбор включается `HARVESTER_MODE=run` в `.env`; кэш живых ответов
  пишется в `data/cache` рядом с фикстурами, и `--offline` потом прочитает и его, поэтому после живого сбора
  удалите всё, кроме файлов `0*_*` (иначе офлайн-демо будет собирать десятки тысяч записей и упрётся в память).
- **MinIO:** образы `minio/minio` и `quay.io` недоступны, используется архивный `bitnamilegacy/minio` ([решение для релиза нужно отдельным ADR]).
- **Windows:** в репозитории есть `.gitattributes`, фиксирующий окончания строк LF (иначе bash-скрипты в контейнерах падают).
  Если файлы уже были скачаны с CRLF: `git config core.autocrlf false`, затем `git rm -rf --cached . && git reset --hard`
  (**внимание:** `reset --hard` стирает несохранённые локальные правки отслеживаемых файлов; `.env` не затрагивается).
- **Grafana** при старте ставит плагин ClickHouse из интернета; без сети она перезапускается.
- Dockerfile Spark и Go-сервисов скачивают зависимости при сборке, поэтому первой сборке нужен доступ в интернет.
