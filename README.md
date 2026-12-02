# Sci-Pulse

[English](#english) · [Русский](#русский)

---

<a id="english"></a>

## English

**Sci-Pulse** is a data platform about scientific publications and the software projects behind them in
high-energy physics (ROOT, Rucio, XRootD). It collects papers (OpenAlex, arXiv) and a registry of tracked
projects, moves everything through Kafka, stores it in an Iceberg lakehouse (bronze → silver) and serves
ready-made marts from ClickHouse to Grafana.

The full specification is in `SciPulse Platform -part1_document.md`, the work plan in
`scipulse_part1_agents_plan.md`, design decisions in [`docs/adr/`](docs/adr), and the review reports in
[`docs/reviews/`](docs/reviews).

### Status

**Wave 1 is complete and verified end to end on a real Docker Desktop host** (sprints S0–S2: foundation,
contracts, Go core, base infrastructure). Waves 2 (all sources, Airflow, data quality, reconciliation,
observability) and 3 (load testing, chaos, release) are not started.

### Architecture

```
registry-go ──► Postgres ──► Debezium ──► Kafka  cdc.registry.*  ──► ClickHouse replica (v_*_current)
                                           ▲                          │
harvester-go (OpenAlex, arXiv) ─► Kafka  raw.papers.*  ───────────────┤
        invalid records ─► Kafka dlq.papers                           │
                                           │                          ▼
                              Spark  bronze_ingest ─► Iceberg bronze.raw_events
                              Spark  bronze_to_silver ─► silver.papers   (MERGE, sources merged)
                              Spark  enrich_projects ─► project_slugs / repo_links
                              Spark  silver_to_gold_* ─► ClickHouse marts ─► Grafana
```

Services never call each other directly, they exchange Avro events through Kafka (schemas in `contracts/`,
Schema Registry, `BACKWARD` compatibility). Every store has exactly one writer. Everything is published on
`127.0.0.1` only.

### What Wave 1 delivered

| Area | Result |
| --- | --- |
| Contracts | Seven Avro schemas (`paper.v1` with `comments`/`journal_ref`, `dlq_envelope.v1`, code and synthetic events), registered idempotently with `BACKWARD` compatibility |
| `registry-go` | CRUD API (chi, pgx, `X-API-Key`, problem+json), migrations up/down, `REPLICA IDENTITY FULL` and publication for CDC |
| CDC | Debezium → `cdc.registry.public.*` → ClickHouse replica with `v_*_current` views; measured freshness p95 ≈ 1.5 s (target < 2 s) |
| `harvester-go` | OpenAlex and arXiv, `map → validate → route`, DLQ with reason codes, `run` / `--once` / `--offline`, cursor advances only after Kafka acknowledged the batch |
| `loadgen-go` | Skeleton service (health, metrics); the load generator itself belongs to Wave 3 |
| Lakehouse | Iceberg (JDBC catalog, MinIO): `bronze_ingest`, idempotent `bronze_to_silver` (records of one paper from several sources are merged), `enrich_projects`, gold marts |
| ClickHouse | Replicated registry, `dm_research_trends`, `dm_hep_software_impact` (+ view with registry data), read-only Grafana user |
| Platform | Docker Compose (`core` profile), health checks, memory limits, Prometheus, Grafana |
| Decisions | ADR-001…005, ADR-110, ADR-006 (OpenAlex on the free plan), ADR-007 (project attribution) |

It was verified live: stack from scratch → seed → CDC → offline harvest (3 OpenAlex + 2 arXiv records, 11 DLQ)
→ bronze → silver (3 papers) → projects → marts (4 rows) → Grafana. The live run found about twenty defects
that unit tests could not (CRLF on Windows, unavailable images, memory limits, `MERGE` on re-runs, Array
columns over JDBC, Grafana permissions); each one was fixed with a regression test. See `docs/reviews/`.

### Quick start

Requirements: Docker (Docker Desktop on Windows) and about 6 GB of free memory. `make` is optional: every
Makefile target expands to a plain `docker compose` command, shown below.

```bash
cp .env.example .env                                   # PowerShell: copy .env.example .env
docker compose --profile core up -d --build --wait     # the whole core stack (first start is slow)
docker compose --profile core ps                       # services healthy, *-init containers Exited (0)
```

Seed the sample projects (ROOT, Rucio, XRootD). Python is not needed, it runs in a container:

```bash
docker run --rm --network scipulse_scipulse -v "$PWD/reference:/r:ro" \
  -e SEED_URL=http://registry:8080 -e REGISTRY_API_KEY=scipulse-registry-dev-key-change-me \
  python:3.12-alpine python /r/seed_registry.py
```

Grafana: <http://127.0.0.1:3000>.

### How to verify Wave 1

1. **CDC.** `docker compose --profile core exec connect curl -s localhost:8083/connectors/registry-postgres/status`
   shows `RUNNING`; after seeding, `SELECT slug, priority FROM scipulse.v_projects_current` in ClickHouse lists 3 projects.
2. **Harvester.** By default the daemon runs with `--offline` on the fixtures in `data/cache`: 3 OpenAlex records,
   2 arXiv records and 11 in `dlq.papers` (check with `kafka-get-offsets.sh`, summing partitions).
3. **Spark slice.** Run the jobs from the `spark` container (`S` below is
   `docker compose --profile core --profile spark run --rm spark /opt/spark/bin/spark-submit --master "local[*]"`):
   `S /opt/spark/jobs/bronze_ingest.py --trigger availableNow`, then `bronze_to_silver.py`, `enrich_projects.py`,
   `silver_to_gold_trends.py`, `silver_to_gold_impact.py`. `verify_lake.py` prints row counts and a sample
   (lines starting with `VERIFY`). `reset_watermark.py` makes `bronze_to_silver` re-read everything; it is safe
   because the write is a `MERGE`.
4. **Marts.** `scipulse.dm_research_trends` and `scipulse.v_hep_software_impact` in ClickHouse, or the same
   queries in Grafana → Explore.

### How papers are attached to projects

See [ADR-007](docs/adr/ADR-007-project-attribution-rules.md). In priority order: a cited GitHub repository of the
project; otherwise a project keyword as a whole word in the title or abstract. Shared topics (for example
`hep-ex`) never attach a project on their own. Results are recomputed on every run, so stale attributions disappear.

### Limitations and notes

- **OpenAlex, free plan.** Sorting and filtering by update date need a paid plan (HTTP 403). The incremental
  cursor uses the publication date, capped at today; `OPENALEX_SORT=updated_date` switches to the paid mode
  ([ADR-006](docs/adr/ADR-006-openalex-incremental-cursor.md)). Edits to already published papers are not
  picked up on the free plan.
- **Harvester daemon** reads fixtures only. Live harvesting needs `HARVESTER_MODE=run` in `.env`. Live responses are
  cached in `data/cache` next to the fixtures and `--offline` will read them too, so after a live run delete
  everything except the `0*_*` files, otherwise the offline demo loads tens of thousands of records and runs out of memory.
- **MinIO** images from `minio/minio` and `quay.io` are unavailable; the archived `bitnamilegacy/minio` is used.
  A different S3 store should be chosen (with an ADR) before a release.
- **Windows.** `.gitattributes` pins LF line endings (CRLF breaks the bash scripts mounted into containers). If the
  files were already cloned with CRLF: `git config core.autocrlf false`, then `git rm -rf --cached . && git reset --hard`
  (**warning:** `reset --hard` discards uncommitted changes to tracked files; `.env` is not affected).
- **Grafana** installs the ClickHouse plugin from the internet at start-up; without a network it restarts.
- Docker builds of the Spark image and the Go services download dependencies, so the first build needs internet access.
- Open items: `from_avro` uses the fixed `paper.v1` schema instead of the writer schema from the registry; the
  `MERGE ... OR` condition may hit a cardinality check if duplicates already exist in silver.

### Repository layout

```
contracts/                Avro schemas
services/common-go/       shared Go library (kafka, avro, config, obs)
services/registry-go/     project registry API
services/harvester-go/    OpenAlex / arXiv harvester
services/loadgen-go/      load generator skeleton
platform/                 infrastructure: kafka, postgres, minio, clickhouse, spark, debezium, prometheus, grafana
reference/                seed data and topic map
data/cache/               offline fixtures
docs/adr/                 architecture decisions
docs/reviews/             review and acceptance reports
tests/                    cross-service tests
```

### Roadmap

- **Wave 2** (S3–S4): all sources (INSPIRE, GitHub, GH Archive, Zenodo), Airflow, data-quality gates, reconciliation of the fast and batch paths, observability, entity linking (paper ↔ repository).
- **Wave 3** (S5–S6): load testing, chaos scenarios, release v1.0.

---

<a id="русский"></a>

## Русский

**Sci-Pulse** — платформа данных о научных публикациях и программных проектах, которые за ними стоят, в физике высоких
энергий (ROOT, Rucio, XRootD). Она собирает статьи (OpenAlex, arXiv) и реестр отслеживаемых проектов, пропускает всё
через Kafka, хранит в озере Iceberg (bronze → silver) и отдаёт готовые витрины из ClickHouse в Grafana.

Полное ТЗ: `SciPulse Platform -part1_document.md`, план работ: `scipulse_part1_agents_plan.md`, архитектурные решения:
[`docs/adr/`](docs/adr), отчёты ревью: [`docs/reviews/`](docs/reviews).

### Состояние

**Волна 1 завершена и проверена сквозным прогоном на настоящем Docker Desktop** (спринты S0–S2: фундамент, контракты,
Go-ядро, базовая инфраструктура). Волны 2 (все источники, Airflow, качество данных, сверка, наблюдаемость) и 3
(нагрузка, chaos, релиз) не начаты.

### Архитектура

```
registry-go ──► Postgres ──► Debezium ──► Kafka  cdc.registry.*  ──► реплика в ClickHouse (v_*_current)
                                           ▲                          │
harvester-go (OpenAlex, arXiv) ─► Kafka  raw.papers.*  ───────────────┤
        невалидные записи ─► Kafka dlq.papers                         │
                                           │                          ▼
                              Spark  bronze_ingest ─► Iceberg bronze.raw_events
                              Spark  bronze_to_silver ─► silver.papers   (MERGE, источники склеиваются)
                              Spark  enrich_projects ─► project_slugs / repo_links
                              Spark  silver_to_gold_* ─► витрины ClickHouse ─► Grafana
```

Сервисы не вызывают друг друга напрямую, а обмениваются Avro-событиями через Kafka (схемы в `contracts/`, Schema Registry,
совместимость `BACKWARD`). У каждого хранилища ровно один писатель. Все порты открыты только на `127.0.0.1`.

### Что дала Волна 1

| Область | Результат |
| --- | --- |
| Контракты | Семь Avro-схем (`paper.v1` с `comments` и `journal_ref`, `dlq_envelope.v1`, события кода и синтетики), идемпотентная регистрация с `BACKWARD` |
| `registry-go` | CRUD API (chi, pgx, `X-API-Key`, problem+json), миграции вверх и вниз, `REPLICA IDENTITY FULL` и публикация для CDC |
| CDC | Debezium → `cdc.registry.public.*` → реплика в ClickHouse с представлениями `v_*_current`; свежесть p95 ≈ 1,5 с (цель < 2 с) |
| `harvester-go` | OpenAlex и arXiv, `map → validate → route`, DLQ с кодами причин, режимы `run` / `--once` / `--offline`, курсор сдвигается только после подтверждения пачки Kafka |
| `loadgen-go` | Каркас сервиса (health, метрики); сам генератор нагрузки относится к Волне 3 |
| Озеро | Iceberg (JDBC-каталог, MinIO): `bronze_ingest`, идемпотентный `bronze_to_silver` (записи одной статьи из нескольких источников склеиваются), `enrich_projects`, gold-витрины |
| ClickHouse | Реплика реестра, `dm_research_trends`, `dm_hep_software_impact` (+ представление с данными реестра), пользователь Grafana только на чтение |
| Платформа | Docker Compose (профиль `core`), health-checks, лимиты памяти, Prometheus, Grafana |
| Решения | ADR-001…005, ADR-110, ADR-006 (OpenAlex на бесплатном плане), ADR-007 (привязка к проектам) |

Проверено вживую: стек с нуля → сид → CDC → офлайн-сбор (3 записи OpenAlex + 2 arXiv, 11 в DLQ) → bronze → silver
(3 статьи) → проекты → витрины (4 строки) → Grafana. Живой прогон нашёл около двадцати дефектов, которых не видели юнит-тесты
(CRLF на Windows, недоступные образы, лимиты памяти, `MERGE` при повторах, массивы через JDBC, права Grafana); каждый
исправлен с регрессионным тестом. См. `docs/reviews/`.

### Быстрый старт

Нужен Docker (Docker Desktop на Windows) и около 6 ГБ свободной памяти. `make` не обязателен: все цели Makefile раскрываются
в обычные команды `docker compose`, они даны ниже.

```bash
cp .env.example .env                                   # PowerShell: copy .env.example .env
docker compose --profile core up -d --build --wait     # весь стек ядра (первый запуск долгий)
docker compose --profile core ps                       # сервисы healthy, контейнеры *-init в состоянии Exited (0)
```

Проекты-образцы (ROOT, Rucio, XRootD) создаёт сид; Python не нужен, он запускается в контейнере:

```bash
docker run --rm --network scipulse_scipulse -v "$PWD/reference:/r:ro" \
  -e SEED_URL=http://registry:8080 -e REGISTRY_API_KEY=scipulse-registry-dev-key-change-me \
  python:3.12-alpine python /r/seed_registry.py
```

Grafana: <http://127.0.0.1:3000>.

### Как проверить Волну 1

1. **CDC.** `docker compose --profile core exec connect curl -s localhost:8083/connectors/registry-postgres/status` показывает
   `RUNNING`; после сида `SELECT slug, priority FROM scipulse.v_projects_current` в ClickHouse выводит 3 проекта.
2. **Harvester.** По умолчанию демон работает с `--offline` на фикстурах из `data/cache`: 3 записи OpenAlex, 2 arXiv
   и 11 в `dlq.papers` (проверка `kafka-get-offsets.sh`, партиции суммируются).
3. **Срез Spark.** Джобы запускаются из контейнера `spark` (ниже `S` = `docker compose --profile core --profile spark run --rm spark /opt/spark/bin/spark-submit --master "local[*]"`):
   `S /opt/spark/jobs/bronze_ingest.py --trigger availableNow`, затем `bronze_to_silver.py`, `enrich_projects.py`,
   `silver_to_gold_trends.py`, `silver_to_gold_impact.py`. `verify_lake.py` печатает счётчики и выборку (строки с `VERIFY`).
   `reset_watermark.py` заставляет `bronze_to_silver` перечитать всё; это безопасно, потому что запись идёт через `MERGE`.
4. **Витрины.** `scipulse.dm_research_trends` и `scipulse.v_hep_software_impact` в ClickHouse или те же запросы в Grafana → Explore.

### Как статьи привязываются к проектам

См. [ADR-007](docs/adr/ADR-007-project-attribution-rules.md). По приоритету: ссылка на GitHub-репозиторий проекта; иначе
ключевое слово проекта как отдельное слово в заголовке или аннотации. Общие темы (например, `hep-ex`) сами по себе проект
не привязывают. Результат пересчитывается при каждом запуске, поэтому устаревшие привязки исчезают.

### Ограничения и примечания

- **OpenAlex, бесплатный план.** Сортировка и фильтр по дате обновления доступны только на платном плане (HTTP 403).
  Инкрементальный курсор идёт по дате публикации с верхней границей «сегодня»; `OPENALEX_SORT=updated_date` включает платный
  режим ([ADR-006](docs/adr/ADR-006-openalex-incremental-cursor.md)). Правки уже вышедших статей на бесплатном плане не подтягиваются.
- **Демон harvester** читает только фикстуры. Живой сбор включается `HARVESTER_MODE=run` в `.env`. Живые ответы кэшируются в
  `data/cache` рядом с фикстурами, и `--offline` прочитает и их, поэтому после живого запуска удалите всё, кроме файлов `0*_*`,
  иначе офлайн-демо загрузит десятки тысяч записей и упрётся в память.
- **MinIO.** Образы `minio/minio` и `quay.io` недоступны, используется архивный `bitnamilegacy/minio`. К релизу нужно
  выбрать другое S3-хранилище (с отдельным ADR).
- **Windows.** `.gitattributes` фиксирует окончания строк LF (CRLF ломает bash-скрипты, монтируемые в контейнеры). Если файлы уже
  скачаны с CRLF: `git config core.autocrlf false`, затем `git rm -rf --cached . && git reset --hard`
  (**внимание:** `reset --hard` стирает несохранённые правки отслеживаемых файлов; `.env` не затрагивается).
- **Grafana** при старте ставит плагин ClickHouse из интернета; без сети она перезапускается.
- Сборка образа Spark и Go-сервисов скачивает зависимости, поэтому первой сборке нужен доступ в интернет.
- Открытые пункты: `from_avro` использует фиксированную схему `paper.v1`, а не writer-схему из реестра; условие
  `MERGE ... OR` может упереться в проверку кардинальности, если дубли уже есть в silver.

### Структура репозитория

```
contracts/                Avro-схемы
services/common-go/       общая Go-библиотека (kafka, avro, config, obs)
services/registry-go/     API реестра проектов
services/harvester-go/    сборщик OpenAlex / arXiv
services/loadgen-go/      каркас генератора нагрузки
platform/                 инфраструктура: kafka, postgres, minio, clickhouse, spark, debezium, prometheus, grafana
reference/                сид-данные и карта тем
data/cache/               офлайн-фикстуры
docs/adr/                 архитектурные решения
docs/reviews/             отчёты ревью и приёмки
tests/                    межсервисные тесты
```

### Дорожная карта

- **Волна 2** (S3–S4): все источники (INSPIRE, GitHub, GH Archive, Zenodo), Airflow, гейты качества данных, сверка быстрого и пакетного путей, наблюдаемость, связывание «статья ↔ репозиторий».
- **Волна 3** (S5–S6): нагрузочное тестирование, chaos-сценарии, релиз v1.0.
