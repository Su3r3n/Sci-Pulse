# Sci-Pulse

[English](#english) · [Русский](#русский)

---

<a id="english"></a>

## English

**Sci-Pulse** is a data platform about scientific publications and the software projects behind them in
high-energy physics (ROOT, Rucio, XRootD). It collects papers (OpenAlex, arXiv, INSPIRE), code data (GitHub, Zenodo,
GH Archive) and a registry of tracked projects, moves everything through Kafka, stores it in an Iceberg lakehouse
(bronze → silver) and serves ready-made marts from ClickHouse to Grafana.

Release **v1.0** (Part 1). The specification is `SciPulse Platform -part1_document.md`, the work plan
`scipulse_part1_agents_plan.md`; the short report is [`docs/report.md`](docs/report.md) (in Russian).

### What is included (Waves 1-3)

| Area | Result |
| --- | --- |
| Sources | OpenAlex, arXiv, INSPIRE, GitHub, Zenodo, GH Archive ([`docs/sources.md`](docs/sources.md)); invalid records go to DLQ with reason codes and can be replayed |
| Registry and CDC | `registry-go` API on Postgres, Debezium → `cdc.registry.*` → ClickHouse replica (`v_*_current`) |
| Contracts | Seven Avro schemas in `contracts/`, Schema Registry, compatibility checked in CI ([`docs/contracts.md`](docs/contracts.md)) |
| Lakehouse | Iceberg (JDBC catalog, MinIO): bronze, silver (`MERGE`), gold marts in ClickHouse |
| Quality | Data-quality gates, reconciliation of the fast and batch paths, Airflow DAGs |
| Observability | Grafana: 5 dashboards and 10 alerts, Prometheus metrics |
| Load and chaos | `loadgen-go`, `make bench`, `make chaos` (scenarios C1-C5) |

### Architecture

```
registry-go ──► Postgres ──► Debezium ──► Kafka  cdc.registry.*  ──► ClickHouse replica (v_*_current)
                                           ▲                          │
harvester-go (OpenAlex, arXiv, INSPIRE,    │                          │
  GitHub, Zenodo, GH Archive) ─► Kafka  raw.papers.* / raw.code.*  ──┤
        invalid records ─► Kafka dlq.papers / dlq.code               │
loadgen-go ─► Kafka load.synthetic ─► ClickHouse bench_events         │
                                           │                          ▼
                              Spark  bronze_ingest ─► Iceberg bronze
                              Spark  bronze_to_silver ─► silver   (MERGE, sources merged)
                              Spark  enrich_projects, link_entities ─► project_slugs / links
                              Spark  silver_to_gold_* ─► ClickHouse marts ─► Grafana
                              Airflow runs the chain; DQ gates and reconciliation check it
```

Services never call each other directly, they exchange Avro events through Kafka. Every store has exactly one
writer. Everything is published on `127.0.0.1` only.

### Quick start

Requirements: Docker (Docker Desktop on Windows) and about 6 GB of free memory for `core`; the full stack with
Airflow needs more.

```bash
cp .env.example .env                                   # PowerShell: copy .env.example .env
```

For the full stack (`full` profile, Airflow) two values in `.env` are **required**: `AIRFLOW_FERNET_KEY` and
`AIRFLOW_JWT_SECRET`. The generation commands are in the comments of `.env.example`.
`scripts/check_env.py` checks them, and `make up-full` calls it first.

```bash
make up-full          # check_env.py, build spark, then core + full profiles
make up               # core only: Kafka, Postgres, Debezium, MinIO, ClickHouse, harvester, Grafana, ...
make seed             # sample projects ROOT, Rucio, XRootD
```

Without `make` (typical on Windows) run the commands of the Makefile recipes by hand; use `py -3` for Python
(`py -3 scripts/check_env.py`, or `make ... PYTHON=py` when `make` exists). The core stack:

```bash
docker compose --profile core up -d --build --wait
docker run --rm --network scipulse_scipulse -v "$PWD/reference:/r:ro" \
  -e SEED_URL=http://registry:8080 -e REGISTRY_API_KEY=scipulse-registry-dev-key-change-me \
  python:3.12-alpine python /r/seed_registry.py
```

Grafana: <http://127.0.0.1:3000>. Airflow UI: <http://127.0.0.1:8089> (`full` profile).

### Make targets

| Target | What it does |
| --- | --- |
| `up` / `up-full` | start `core` / `core` + `full` (`up-full` runs `scripts/check_env.py` and builds `spark` first) |
| `down` / `nuke` | stop / stop and delete volumes |
| `topics`, `init-cdc` | create Kafka topics; (re)create the Debezium connector |
| `seed` | create the sample projects through the registry API |
| `demo-slice` | Spark chain: `bronze_ingest`, `bronze_to_silver`, `enrich_projects`, `link_entities`, `dq_silver`, `gold_trends`, `gold_impact`, `dq_gold` |
| `e2e` | offline harvest (`harvester --once --offline`) + `demo-slice` |
| `test` | `go test` for four modules, then `pytest platform/spark tests` |
| `bench`, `chaos` | load benchmark and chaos scenarios (local only, `ARGS="..."`) |

### How to verify

1. **CDC.** `docker compose --profile core exec connect curl -s localhost:8083/connectors/registry-postgres/status`
   shows `RUNNING`; after `make seed`, `SELECT slug, priority FROM scipulse.v_projects_current` lists 3 projects.
2. **Offline slice.** `make e2e` loads the fixtures from `data/cache` and runs the Spark chain through gold.
3. **Tests.** `make test`. Live tests (`tests/integration`) need `INTEGRATION=1` and a running stand.
4. **CI.** [`.github/workflows/ci.yml`](.github/workflows/ci.yml): Go (`gofmt`, `vet`, `test -race` for four modules),
   `pytest`, Spark unit tests in the `platform/spark` image, Avro compatibility of `contracts/*.avsc` in Schema Registry,
   DAG import. The `e2e` job runs only manually (`workflow_dispatch`).

### Measurements

- **Throughput** ([`docs/benchmarks/bench.md`](docs/benchmarks/bench.md)): 1 000-25 000 events/s with no saturation, p95
  latency up to 0.9 s.
- **`bronze_to_silver` on a large batch** (same file): 10k / 100k / 630k papers in 74 / 823 / 4 538 s.
- **Chaos** ([`docs/benchmarks/chaos.md`](docs/benchmarks/chaos.md)): C1-C5 PASS; C3 (ClickHouse stopped) was repeated 10 times, no loss.

### Known limitations

- **MinIO.** The pinned archived image `bitnamilegacy/minio` stays in v1.0; another S3 store is a Part 2 task
  ([ADR-009](docs/adr/ADR-009-object-storage-minio.md)).
- **Kafka engine is at-least-once.** A block can be lost or duplicated when ClickHouse stops; `live_code_1m` has no
  reconciliation ([ADR-010](docs/adr/ADR-010-kafka-engine-at-least-once.md)).
- **Large `bronze_to_silver` batches** (hundreds of thousands of rows) pass but run at the 2 GB memory limit of the Spark container.
- **GH Archive** is currently about 3.5 MB per hour file.
- **Link rule R2:** precision is n/a, no labeled pairs ([`docs/benchmarks/links-precision.md`](docs/benchmarks/links-precision.md)).
- **OpenAlex, free plan.** Incremental cursor by publication date; `OPENALEX_SORT=updated_date` needs a paid plan
  ([ADR-006](docs/adr/ADR-006-openalex-incremental-cursor.md)).
- **Harvester daemon** reads fixtures only by default; live harvesting needs `HARVESTER_MODE=run` in `.env`. Live responses are
  cached in `data/cache/live`; the fixtures are the `0*_*` files.
- **Windows.** `.gitattributes` pins LF line endings (CRLF breaks bash scripts mounted into containers). If files were cloned
  with CRLF: `git config core.autocrlf false`, then `git rm -rf --cached . && git reset --hard`
  (**warning:** `reset --hard` discards uncommitted changes to tracked files; `.env` is not affected).
- The first build downloads dependencies (Spark image, Go modules), so it needs internet access.

### Documentation

| Document | Content |
| --- | --- |
| [`docs/contracts.md`](docs/contracts.md) | Avro contracts: topics, keys, subjects, fields, evolution rules |
| [`docs/runbook.md`](docs/runbook.md) | DQ failure, DLQ replay, reconciliation, backfill, GH Archive, chaos |
| [`docs/sources.md`](docs/sources.md) | Harvester sources and their settings |
| [`docs/adr/`](docs/adr) | Architecture decisions ADR-001 … ADR-010, ADR-110 |
| [`docs/benchmarks/`](docs/benchmarks) | Benchmark, chaos, link precision, methodology |
| [`docs/report.md`](docs/report.md) | Report on Part 1 and a one-minute demo script |
| [`docs/HANDOFF.md`](docs/HANDOFF.md) | Handoff notes: state, open items, environment traps |

### Repository layout

```
contracts/                Avro schemas
services/common-go/       shared Go library (kafka, avro, config, obs)
services/registry-go/     project registry API
services/harvester-go/    harvester (six sources, DLQ replay)
services/loadgen-go/      load generator
platform/                 infrastructure: kafka, postgres, minio, clickhouse, spark, airflow, dq, debezium, prometheus, grafana
reference/                seed data and topic map
scripts/                  bench, chaos, env check, CI contract check
data/cache/               offline fixtures and live cache
docs/                     documentation (see above)
tests/                    cross-service tests
```

---

<a id="русский"></a>

## Русский

**Sci-Pulse** — платформа данных о научных публикациях и программных проектах, которые за ними стоят, в физике высоких
энергий (ROOT, Rucio, XRootD). Она собирает статьи (OpenAlex, arXiv, INSPIRE), данные о коде (GitHub, Zenodo, GH Archive)
и реестр отслеживаемых проектов, пропускает всё через Kafka, хранит в озере Iceberg (bronze → silver) и отдаёт готовые
витрины из ClickHouse в Grafana.

Релиз **v1.0** (Часть 1). ТЗ: `SciPulse Platform -part1_document.md`, план работ: `scipulse_part1_agents_plan.md`,
краткий отчёт: [`docs/report.md`](docs/report.md).

### Что входит (Волны 1-3)

| Область | Результат |
| --- | --- |
| Источники | OpenAlex, arXiv, INSPIRE, GitHub, Zenodo, GH Archive ([`docs/sources.md`](docs/sources.md)); невалидные записи уходят в DLQ с кодами причин и повторяются replay |
| Реестр и CDC | API `registry-go` на Postgres, Debezium → `cdc.registry.*` → реплика в ClickHouse (`v_*_current`) |
| Контракты | Семь Avro-схем в `contracts/`, Schema Registry, совместимость проверяется в CI ([`docs/contracts.md`](docs/contracts.md)) |
| Озеро | Iceberg (JDBC-каталог, MinIO): bronze, silver (`MERGE`), gold-витрины в ClickHouse |
| Качество | Гейты DQ, сверка быстрого и пакетного путей, DAG Airflow |
| Наблюдаемость | Grafana: 5 дашбордов и 10 алертов, метрики Prometheus |
| Нагрузка и chaos | `loadgen-go`, `make bench`, `make chaos` (сценарии C1-C5) |

### Архитектура

```
registry-go ──► Postgres ──► Debezium ──► Kafka  cdc.registry.*  ──► реплика в ClickHouse (v_*_current)
                                           ▲                          │
harvester-go (OpenAlex, arXiv, INSPIRE,    │                          │
  GitHub, Zenodo, GH Archive) ─► Kafka  raw.papers.* / raw.code.*  ──┤
        невалидные записи ─► Kafka dlq.papers / dlq.code             │
loadgen-go ─► Kafka load.synthetic ─► ClickHouse bench_events         │
                                           │                          ▼
                              Spark  bronze_ingest ─► Iceberg bronze
                              Spark  bronze_to_silver ─► silver   (MERGE, источники склеиваются)
                              Spark  enrich_projects, link_entities ─► project_slugs / связи
                              Spark  silver_to_gold_* ─► витрины ClickHouse ─► Grafana
                              Airflow гоняет цепочку; гейты DQ и сверка её проверяют
```

Сервисы не вызывают друг друга напрямую, а обмениваются Avro-событиями через Kafka. У каждого хранилища ровно один писатель.
Все порты открыты только на `127.0.0.1`.

### Быстрый старт

Нужен Docker (Docker Desktop на Windows) и около 6 ГБ свободной памяти для `core`; полному стеку с Airflow нужно больше.

```bash
cp .env.example .env                                   # PowerShell: copy .env.example .env
```

Для полного стека (профиль `full`, Airflow) в `.env` **обязательны** два значения: `AIRFLOW_FERNET_KEY` и
`AIRFLOW_JWT_SECRET`. Команды генерации лежат в комментариях `.env.example`. `scripts/check_env.py` их проверяет,
`make up-full` вызывает его первым.

```bash
make up-full          # check_env.py, сборка spark, затем профили core + full
make up               # только core: Kafka, Postgres, Debezium, MinIO, ClickHouse, harvester, Grafana, ...
make seed             # проекты-образцы ROOT, Rucio, XRootD
```

Без `make` (типично для Windows) команды из рецептов Makefile выполняются вручную; Python запускается через `py -3`
(`py -3 scripts/check_env.py`, а при наличии `make` — `make ... PYTHON=py`). Ядро:

```bash
docker compose --profile core up -d --build --wait
docker run --rm --network scipulse_scipulse -v "$PWD/reference:/r:ro" \
  -e SEED_URL=http://registry:8080 -e REGISTRY_API_KEY=scipulse-registry-dev-key-change-me \
  python:3.12-alpine python /r/seed_registry.py
```

Grafana: <http://127.0.0.1:3000>. Интерфейс Airflow: <http://127.0.0.1:8089> (профиль `full`).

### Цели Make

| Цель | Что делает |
| --- | --- |
| `up` / `up-full` | запуск `core` / `core` + `full` (`up-full` сначала запускает `scripts/check_env.py` и собирает `spark`) |
| `down` / `nuke` | остановка / остановка с удалением томов |
| `topics`, `init-cdc` | создать топики Kafka; (пере)создать коннектор Debezium |
| `seed` | создать проекты-образцы через API реестра |
| `demo-slice` | цепочка Spark: `bronze_ingest`, `bronze_to_silver`, `enrich_projects`, `link_entities`, `dq_silver`, `gold_trends`, `gold_impact`, `dq_gold` |
| `e2e` | офлайн-сбор (`harvester --once --offline`) + `demo-slice` |
| `test` | `go test` по четырём модулям, затем `pytest platform/spark tests` |
| `bench`, `chaos` | нагрузочный замер и chaos-сценарии (только локально, `ARGS="..."`) |

### Как проверить

1. **CDC.** `docker compose --profile core exec connect curl -s localhost:8083/connectors/registry-postgres/status` показывает
   `RUNNING`; после `make seed` запрос `SELECT slug, priority FROM scipulse.v_projects_current` выводит 3 проекта.
2. **Офлайн-срез.** `make e2e` грузит фикстуры из `data/cache` и проводит цепочку Spark до gold.
3. **Тесты.** `make test`. Живые тесты (`tests/integration`) требуют `INTEGRATION=1` и поднятый стенд.
4. **CI.** [`.github/workflows/ci.yml`](.github/workflows/ci.yml): Go (`gofmt`, `vet`, `test -race` для четырёх модулей),
   `pytest`, юнит-тесты Spark в образе `platform/spark`, совместимость Avro `contracts/*.avsc` в Schema Registry,
   импорт DAG. Job `e2e` запускается только вручную (`workflow_dispatch`).

### Результаты замеров

- **Пропускная способность** ([`docs/benchmarks/bench.md`](docs/benchmarks/bench.md)): 1 000-25 000 соб/с без насыщения,
  p95 задержки до 0,9 с.
- **`bronze_to_silver` на большом батче** (тот же файл): 10k / 100k / 630k статей за 74 / 823 / 4 538 с.
- **Chaos** ([`docs/benchmarks/chaos.md`](docs/benchmarks/chaos.md)): C1-C5 PASS; C3 (остановка ClickHouse) повторён 10 раз, потерь нет.

### Известные ограничения

- **MinIO.** В v1.0 остаётся закреплённый архивный образ `bitnamilegacy/minio`; другое S3-хранилище — задача Части 2
  ([ADR-009](docs/adr/ADR-009-object-storage-minio.md)).
- **Kafka engine даёт at-least-once.** При остановке ClickHouse блок может потеряться или задвоиться; у `live_code_1m` нет
  сверки ([ADR-010](docs/adr/ADR-010-kafka-engine-at-least-once.md)).
- **Большие батчи `bronze_to_silver`** (сотни тысяч строк) проходят, но работают на пределе памяти 2 ГБ контейнера Spark.
- **GH Archive** сейчас весит около 3,5 МБ на часовой файл.
- **Правило связей R2:** precision n/a, размеченных пар нет ([`docs/benchmarks/links-precision.md`](docs/benchmarks/links-precision.md)).
- **OpenAlex, бесплатный план.** Курсор по дате публикации; `OPENALEX_SORT=updated_date` требует платного плана
  ([ADR-006](docs/adr/ADR-006-openalex-incremental-cursor.md)).
- **Демон harvester** по умолчанию читает только фикстуры; живой сбор включается `HARVESTER_MODE=run` в `.env`. Живые ответы
  кэшируются в `data/cache/live`; фикстуры — файлы `0*_*`.
- **Windows.** `.gitattributes` фиксирует окончания строк LF (CRLF ломает bash-скрипты, монтируемые в контейнеры). Если файлы
  скачаны с CRLF: `git config core.autocrlf false`, затем `git rm -rf --cached . && git reset --hard`
  (**внимание:** `reset --hard` стирает несохранённые правки отслеживаемых файлов; `.env` не затрагивается).
- Первой сборке нужен интернет: скачиваются зависимости (образ Spark, модули Go).

### Документация

| Документ | Содержание |
| --- | --- |
| [`docs/contracts.md`](docs/contracts.md) | Avro-контракты: топики, ключи, subject-ы, поля, правила эволюции |
| [`docs/runbook.md`](docs/runbook.md) | Провал DQ, replay DLQ, сверка, бэкфилл, GH Archive, chaos |
| [`docs/sources.md`](docs/sources.md) | Источники harvester и их настройки |
| [`docs/adr/`](docs/adr) | Архитектурные решения ADR-001 … ADR-010, ADR-110 |
| [`docs/benchmarks/`](docs/benchmarks) | Бенчмарк, chaos, точность связей, методика |
| [`docs/report.md`](docs/report.md) | Отчёт о Части 1 и сценарий видео на минуту |
| [`docs/HANDOFF.md`](docs/HANDOFF.md) | Передача дел: состояние, открытые пункты, ловушки среды |

### Структура репозитория

```
contracts/                Avro-схемы
services/common-go/       общая Go-библиотека (kafka, avro, config, obs)
services/registry-go/     API реестра проектов
services/harvester-go/    сборщик (шесть источников, replay DLQ)
services/loadgen-go/      генератор нагрузки
platform/                 инфраструктура: kafka, postgres, minio, clickhouse, spark, airflow, dq, debezium, prometheus, grafana
reference/                сид-данные и карта тем
scripts/                  bench, chaos, проверка env, проверка контрактов в CI
data/cache/               офлайн-фикстуры и живой кэш
docs/                     документация (см. выше)
tests/                    межсервисные тесты
```
