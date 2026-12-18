# План S5 (Волна 3): нагрузка, chaos, тюнинг

> **Статус: утверждён владельцем 2026-12-16 («да, по рекомендациям»):** `mem_limit` loadgen и Kafka можно поднимать только на время замера с записью в отчёт; хвосты Волны 2 переносятся в S6; CI остаётся в S6-4. Основа: ТЗ §5.6, §7.1, §9.3, §10.6–10.10, §11.1–11.3; `scipulse_part1_agents_plan.md` (Волна 3).
> Стенд: Windows + Docker Desktop (12 CPU, 23,5 ГБ). `make` на стенде нет, поэтому скрипты запускаются и через `python`.

**Что уже есть.** Контракт `synthetic_event.v1` и топик `load.synthetic` (6 партиций, 1 день) созданы и зарегистрированы, таблица `bench_events` создана. Р-5 (`REPLACE PARTITION`) и Р-6 (`max_slot_wal_keep_size=2GB`) приняты, таймаут доставки продюсера 150 с (C1). Loadgen пока только каркас: HTTP-API без генерации.

## 1. Задачи

| ID | Кто | Цель и файлы | Готово, когда |
|---|---|---|---|
| S5-1a | coder-1 | Генератор loadgen: пейсер на token bucket, воркеры, профили `steady` и `burst`, фоновые 30–50 событий/с; Avro `synthetic_event.v1` по schema id из SR. Файлы: `services/loadgen-go/**` | На 1 000 событий/с `achieved` ≥ 0,98 `offered`; стоп по `DELETE` и SIGTERM досылает буфер |
| S5-1b | coder-2 | `synthetic_queue` (Kafka engine, группа `ch_synthetic`) → MV → `bench_events`; дашборд Benchmark (§9.3), гранты `grafana_ro`. Файлы: `platform/clickhouse/02_queues.sql`, `platform/grafana/dashboards/benchmark.json` | События доходят до `bench_events`, задержка видна на дашборде |
| S5-2 | tester | Методика `docs/benchmarks/methodology.md`: ступени, прогрев, метрики, критерий насыщения | Документ принят владельцем |
| S5-3 | tester | `scripts/bench.py` (+ цель `bench`): ступени 1k, 2.5k, 5k, 10k, 15k, 20k, 25k событий/с по 60 с. Время `bronze_to_silver` на трёх объёмах. Проверка изоляции (0 синтетики в silver/gold). Отчёт `docs/benchmarks/bench.md` и `bench.csv` | Числа измерены на стенде; Р-9: пороги алертов пересмотрены по замерам |
| S5-4 | tester | `scripts/chaos.py` (+ цель `chaos`): C1–C5 под фоновой нагрузкой 1 000/с, `--only Cn`. Отчёт `docs/benchmarks/chaos.md` и `chaos_log.csv` (`scenario,fault_start,fault_end,recovered_at`, UTC) | Для каждого сценария есть «отправлено против сохранено» и время восстановления |
| S5-5 | оркестратор | Одно изменение (`kafka_num_consumers` у `synthetic_queue`: 1 → 3) и замер «до/после» | Сравнение записано в `bench.md` |
| S5-6 | оркестратор | `docs/runbook.md` (сценарии chaos), HANDOFF, SPRINT | Документы обновлены |

## 2. Контракты

**loadgen HTTP (§5.6):**
- `POST /api/v1/stress-test?rate=N&duration=D&profile=steady|burst`: `202 {"run_id", "rate", "duration", "profile"}`. Если прогон уже идёт, `409`.
- `DELETE /api/v1/stress-test`: стоп, возврат к фону.
- `GET /api/v1/status`: `{state: idle|running, run_id, rate, profile, started_at, sent, errors, offered_rate, achieved_rate}`.
- `burst`: 5 с на 2×N, затем 5 с на 0, в среднем N.
- Env: `LOADGEN_BASE_RATE` (40, 0 отключает фон), `LOADGEN_LINGER_MS` (5), `LOADGEN_BATCH_MAX_BYTES` (1 МБ), `LOADGEN_WORKERS` (4).
- Метрики: `loadgen_offered_rate`, `loadgen_achieved_rate`, `loadgen_produce_errors_total`, новая `loadgen_sent_total` (для chaos).

**Событие:**
- Поля: `event_type` из фиксированного набора, `country` из списка ISO-кодов, `latency_ms`, `bytes`, `produced_at` (момент отправки, мкс), `synthetic=true`.
- Ключа нет. Подтверждение `acks=all`.

**ClickHouse:**
- `synthetic_queue`: формат `AvroConfluent`, `kafka_num_consumers = 1` до S5-5.
- `ingested_at = now64(6)` в MV. Задержка e2e = `ingested_at − produced_at`.

**bench.py:** читает status loadgen, `bench_events`, Prometheus (lag `ch_synthetic`), `docker stats` (память контейнеров: cAdvisor в Prometheus нет) и пишет строку на ступень:

`rate_offered, rate_achieved, rows, p50_ms, p95_ms, p99_ms, max_lag, peak_mem_mb`

Насыщение: `achieved < 0,9·offered` или `p95 > 10 с`. После двух ступеней подряд с насыщением прогон останавливается.

**chaos.py:** сбои только через `docker compose stop|kill|start`. Тома никогда не трогаются. Сценарии:

| Сценарий | Сбой | Как восстанавливаемся и что проверяем |
|---|---|---|
| C1 | `kafka` на 60 с | `sent` против строк `bench_events` |
| C2 | `connect` на 60 с, в это время 3 правки реестра | Правки появились в `v_projects_current` |
| C3 | `clickhouse` на 60 с | Lag дочитан; сверка окна, `duplicate` лечится `--repair` |
| C4 | `kill` spark-задачи `bronze_to_silver` посреди батча | Повтор; число строк silver и контрольная сумма прежние |
| C5 | `kill` harvester посреди `--once` | Все `source_id` в silver, дубли только в bronze |

`recovered_at`: момент, когда lag вернулся к 0 и `p95` к уровню до сбоя.

## 3. Порядок

1. S5-1a, S5-1b и S5-2 параллельно. Tester пишет каркас `bench.py` и `chaos.py` с юнит-тестами разбора и отчёта.
2. Живой прогон: `make bench` (S5-3), затем S5-5, затем `make chaos` (S5-4).
3. Критик смотрит дифф, затем документы (S5-6). Коммит по правилу «тесты зелёные — коммитить».

## 4. Тесты

- Юнит Go: пейсер держит темп ±2 % на 1–25k (фейковые часы); `burst` в среднем N; `409` на второй прогон; `DELETE` останавливает; ошибка продюсера считается.
- Юнит Python: расчёт перцентилей и насыщения; формат `chaos_log.csv`; сценарий без восстановления за таймаут даёт FAIL, а не зависание.
- Изоляция (§11.1, NFR-8): статическая проверка, что ни один job не читает `load.synthetic`, и SQL-проверка на стенде.
- Живые прогоны: на стенде, не в CI.

## 5. Риски и вопросы владельцу

1. 25k/с на Docker Desktop может не получиться (Kafka 1 ГБ, loadgen 128 МБ). По ТЗ §10.10 записываем измеренные числа. Можно ли поднимать `mem_limit` loadgen и Kafka на время замера?
2. C4 зависит от тайминга: задача должна быть убита посреди батча. Если не получается, срезаем chaos до C1, C3, C4 (§10.10).
3. Хвосты Волны 2 (S3-M1, S3-M3, S3-M6/M7, C2-I2, P2-I1, P6-I1, P6-I2, P7-I2, m8, MERGE с `OR`, `CONSTRAINTS`, MinIO). Варианты: отдельная задача F в S5 или S6.
4. CI (`.github/workflows/ci.yml`): по ТЗ S6-4, оставляю там.
