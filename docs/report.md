# Отчёт о Части 1 (v1.0)

## Цель

Платформа данных о научных статьях и программных проектах физики высоких энергий (ROOT, Rucio, XRootD): сбор из шести
источников, озеро Iceberg, витрины в ClickHouse, дашборды и алерты в Grafana, проверка качества, нагрузки и отказов
(ТЗ `SciPulse Platform -part1_document.md`).

## Архитектура

- Сервисы обмениваются Avro-событиями через Kafka (KRaft), схемы в `contracts/` проверяются Schema Registry ([contracts.md](contracts.md)).
- `registry-go` + Postgres + Debezium дают реестр проектов и его реплику в ClickHouse (`v_*_current`).
- `harvester-go` собирает OpenAlex, arXiv, INSPIRE, GitHub, Zenodo, GH Archive; брак уходит в DLQ и повторяется replay.
- Spark: bronze (Iceberg на MinIO) → silver (`MERGE`) → gold (витрины ClickHouse); быстрый путь Kafka → ClickHouse параллельно.
- Airflow запускает цепочку, гейты DQ и сверка двух путей проверяют результат.
- Grafana + Prometheus: 5 дашбордов, 10 алертов; `loadgen-go` и `scripts/bench.py`, `scripts/chaos.py` дают нагрузку и сбои.

## Что сделано по волнам

- **Волна 1 (S0-S2):** контракты, `registry-go`, CDC, `harvester-go` (OpenAlex, arXiv), озеро и первые витрины, `core`-профиль compose.
- **Волна 2 (S3-S4):** гейты DQ, сверка, DAG Airflow, алерты и дашборды, источники INSPIRE, GitHub, Zenodo, связывание статья ↔ репозиторий.
- **Волна 3 (S5-S6):** генератор нагрузки, бенчмарк, chaos C1-C5, источник GH Archive, CI в GitHub Actions
  ([`.github/workflows/ci.yml`](../.github/workflows/ci.yml): Go с `-race`, pytest, Spark в образе, совместимость схем, импорт DAG;
  e2e вручную), документация.

## Ключевые числа

- Пропускная способность: 1 000-25 000 соб/с без насыщения, p95 ≤ 0,9 с ([bench.md](benchmarks/bench.md)).
- `bronze_to_silver`: 10k / 100k / 630k статей за 74 / 823 / 4 538 с (там же).
- Chaos C1-C5: PASS; первый прогон C3 потерял около 1 000 событий, 11 следующих — без потерь; причина и сверка в [ADR-010](adr/ADR-010-kafka-engine-at-least-once.md) ([chaos.md](benchmarks/chaos.md)).
- Свежесть CDC: p95 около 1,5 с при цели < 2 с.
- Точность связей: R1 1,00 (5 пар), R3 0,91 (43 пары), всего 0,92 на 48 парах; R2 n/a ([links-precision.md](benchmarks/links-precision.md)).

## Решения (ADR)

- [ADR-001](adr/ADR-001-message-broker-kraft.md): Kafka в режиме KRaft.
- [ADR-002](adr/ADR-002-serving-olap-clickhouse.md): ClickHouse как витринный слой, запись gold через `*_stage`.
- [ADR-003](adr/ADR-003-bronze-ingestion-engine.md): bronze пишет Spark Structured Streaming.
- [ADR-004](adr/ADR-004-cdc-serialization-format.md): формат CDC-сообщений, лимит WAL слота.
- [ADR-005](adr/ADR-005-data-quality-framework.md): инструмент DQ и гейты.
- [ADR-006](adr/ADR-006-openalex-incremental-cursor.md): курсор OpenAlex по дате публикации.
- [ADR-007](adr/ADR-007-project-attribution-rules.md): правила привязки статей к проектам.
- [ADR-008](adr/ADR-008-alert-thresholds-from-benchmark.md): пороги алертов по замерам.
- [ADR-009](adr/ADR-009-object-storage-minio.md): MinIO остаётся в v1.0.
- [ADR-010](adr/ADR-010-kafka-engine-at-least-once.md): Kafka engine — at-least-once.
- [ADR-110](adr/ADR-110-airflow-profiles-and-spark-execution.md): профили Airflow и запуск Spark.

## Известные ограничения

- Образ `bitnamilegacy/minio` архивный (ADR-009).
- Kafka engine ClickHouse: возможна потеря или дубль блока при остановке; у `live_code_1m` нет сверки (ADR-010).
- Большой батч `bronze_to_silver` работает на пределе памяти 2 ГБ контейнера Spark.
- GH Archive сейчас около 3,5 МБ на час ([sources.md](sources.md)).
- Правило связей R2: precision n/a, размеченных пар нет.
- OpenAlex на бесплатном плане: правки уже вышедших статей не подтягиваются.

## Что в Часть 2

- Заменить MinIO на поддерживаемое S3-хранилище (ADR-009).
- Сверка для `live_code_1m` и разбор потерь Kafka engine.
- Разметка пар для R2 и расширение разметки R1/R3.
- Ускорение `bronze_to_silver` на больших батчах (больше памяти драйверу, `broadcast` справочника arXiv → DOI).
- Остальные открытые пункты в [HANDOFF.md](HANDOFF.md).

## Сценарий видео (1 минута)

1. **Запуск (0:00-0:10).** В терминале `make up-full`; показать `docker compose --profile core --profile full ps`: сервисы healthy.
2. **Витрина (0:10-0:20).** Grafana `http://127.0.0.1:3000`, дашборд Research trends: динамика статей по темам.
3. **Нагрузка (0:20-0:35).** `curl -X POST "http://127.0.0.1:8084/api/v1/stress-test?rate=5000&duration=60s&profile=steady"`;
   открыть дашборд Benchmark: графики rate, lag `ch_synthetic`, задержка p50/p95/p99.
4. **Сбой (0:35-0:50).** `python scripts/chaos.py --only C3` (ClickHouse останавливается на 60 с); на Benchmark видно паузу в
   `bench_events`, затем восстановление.
5. **Итог (0:50-1:00).** Открыть `docs/benchmarks/chaos.md`: C3 PASS; сказать, что первый прогон потерял около 1 000 событий, а 11 следующих потерь не дали; показать дашборд Pipeline Health (DQ и сверка).
