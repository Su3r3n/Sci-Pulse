# Методика нагрузочных замеров (S5-2)

Основа: ТЗ §5.6, §7.1, §10.10, §11.1–11.2; план `docs/plans/wave3-s5-plan.md`. Запуск: `make bench` / `make chaos` или `python scripts/bench.py` / `python scripts/chaos.py` из корня репозитория.

## 1. Что измеряем

Путь синтетики: `loadgen` -> Kafka `load.synthetic` (Avro `synthetic_event.v1`, `acks=all`) -> ClickHouse `synthetic_queue` (Kafka engine, группа `ch_synthetic`) -> MV `mv_synthetic_bench` -> `bench_events`. Пропускная способность и задержка e2e. Gold и silver синтетику не читают (NFR-8).

## 2. Ступени, прогрев, длительность

- Ступени по умолчанию: 1 000, 2 500, 5 000, 10 000, 15 000, 20 000, 25 000 событий/с (`--steps`), профиль `steady`.
- Длительность ступени 60 с (`--duration`). Первые 10 с (`--warmup`) в замер не входят: окно замера `[start+10 с; start+60 с)` по `produced_at`, где `start` берётся из `started_at` статуса loadgen (его часы), иначе из часов хоста.
- После ступени скрипт ждёт `idle` loadgen, затем lag группы `ch_synthetic` = 0 (до 120 с) и только потом считает строки, чтобы события окна успели дойти до ClickHouse. Между ступенями пауза 15 с.
- Фон loadgen (`LOADGEN_BASE_RATE`, 30–50 соб/с) работает всегда и входит в `bench_events`; на ступени от 1 000 соб/с это не более 5 %, на оценку насыщения не влияет. Для чистоты можно запускать со `LOADGEN_BASE_RATE=0`.

## 3. Метрики и формулы

| Метрика | Источник | Формула |
|---|---|---|
| `rate_offered` | параметр ступени | N |
| `rate_achieved` | `sent` из `GET /api/v1/status` (максимум по опросам и финальный статус) | `sent / duration` |
| `rows` | `bench_events` | `count()` в окне замера |
| `p50_ms`, `p95_ms`, `p99_ms` | `bench_events` | `quantiles(0.5,0.95,0.99)((ingested_at - produced_at)/1000)` в мс, в окне замера (ClickHouse считает приближённо) |
| `max_lag` | Prometheus | максимум `sum(clamp_min(kafka_consumergroup_lag{consumergroup="ch_synthetic"}, 0))` (партиция без коммита даёт -1), опрос раз в 2 с на ступени и при дренаже |
| `peak_mem_mb` | `docker stats --no-stream` (флаг `--docker-stats`) | пик суммы `MemUsage` всех запущенных контейнеров по опросам; cAdvisor в стенде нет |

`ingested_at = now64(6)` в MV, `produced_at` ставит loadgen в момент отправки (мкс), поэтому задержка включает буферизацию продюсера (linger, батч), Kafka и poll Kafka engine ClickHouse. Часы хоста Docker Desktop и контейнеров общие (одна VM), поправка на сдвиг не вводится.

Выходные файлы: `docs/benchmarks/bench.csv` (колонки ровно `rate_offered,rate_achieved,rows,p50_ms,p95_ms,p99_ms,max_lag,peak_mem_mb`) и `bench.md`.

## 4. Критерий насыщения

Ступень насыщена, если `achieved < 0,9 * offered` или `p95 > 10 000 мс`. После двух насыщенных ступеней подряд прогон останавливается. Пропускная способность стенда = последняя ненасыщенная ступень. При насыщении на любой ступени записываем измеренные числа без подгонки (ТЗ §10.10).

## 5. Как читать результаты

- `achieved` ниже `offered`, `rows` близко к `achieved * 50`: узкое место на стороне loadgen/Kafka-продюсера (CPU loadgen, `mem_limit`, linger).
- `achieved` держится, но растут `max_lag` и p95: узкое место в ClickHouse или в числе консьюмеров `synthetic_queue` (`kafka_num_consumers`, предмет S5-5).
- `rows` меньше `sent`: потери или недоставка; проверить ошибки продюсера (`loadgen_produce_errors_total`) и lag.
- Рост `p99` при ровном `p95` - периодические паузы (слияния, flush).
- Пики памяти сравнивать с `mem_limit` сервисов: упор в лимит означает OOM-риск, а не пропускную способность.
- Сравнение «до/после» (S5-5) делается теми же ступенями и теми же условиями; в `bench.md` записывается изменённый параметр.

## 6. Проверка изоляции синтетики (NFR-8, ТЗ §11.1)

`python scripts/bench.py --isolation-only`:
1. Статически: `platform/spark`, `platform/etl`, `platform/dq`, `platform/airflow` не содержат `load.synthetic`.
2. В ClickHouse: единственная Kafka-таблица на `load.synthetic` - `synthetic_queue`; единственные объекты, ссылающиеся на синтетику/`bench_events`, - `synthetic_queue`, `mv_synthetic_bench`, `bench_events`; у таблиц `dm_*` нет колонки `synthetic`.

## 7. Chaos (C1–C5)

Фоновая нагрузка 1 000 соб/с на всё время сценария: 20 с до сбоя (по ним снимается базовый p95), сбой 60 с, затем 180 с после. Сбои только через `docker compose --profile core --profile full stop|kill|start <service>`; `down`, `-v`, `rm`, `volume` не применяются, тома не трогаются (C4/C5 убивают одноразовый контейнер, запущенный самим скриптом, через `docker kill`).

`recovered_at`: первый момент, когда lag `ch_synthetic` не больше потока за 1 с (`--rate`; под нагрузкой ровно 0 почти не бывает, ClickHouse читает блоками) и p95 за последние 10 с не больше базового p95 x 1,5 (нет строк за 10 с - условие по p95 считается выполненным). Для C2 дополнительно правки реестра видны в `v_projects_current`; для C4/C5 - повтор завершён и контрольные суммы silver совпали. Таймаут 600 с (`--recovery-timeout`): по истечении сценарий получает FAIL, `recovered_at` пуст.

Отчёт для каждого сценария: `loadgen_sent_total` до/после (сумма по серии, включая фон) против строк `bench_events` с `produced_at` после старта сценария; `rows >= sent * 0,999` считается без потерь; `rows > sent` - дубли (C3 допускает, лечится `reconcile --repair`). Журнал `docs/benchmarks/chaos_log.csv`: `scenario,fault_start,fault_end,recovered_at`, UTC ISO-8601; он же разметка для части 2.

## 8. Ограничения стенда

- Windows + Docker Desktop (WSL2/Hyper-V), 12 CPU, 23,5 ГБ на все контейнеры сразу: Kafka (1 ГБ), ClickHouse, Spark и Airflow делят ресурсы с loadgen (128 МБ). Результаты не переносятся на сервер; это сравнение «до/после» на одном стенде.
- Нагрузка и замер идут на одной машине: сам скрипт, `docker stats` и Prometheus добавляют шум. `docker stats --no-stream` занимает 1–2 с на опрос.
- Поднятие `mem_limit` loadgen и Kafka допускается только на время замера и обязательно записывается в `bench.md` (`--note`).
- Ступени 20–25 тыс. соб/с могут упереться в стенд раньше, чем в архитектуру; это фиксируется как результат.
- Перцентили ClickHouse приближённые; на ступени 1 000 соб/с в окне 50 с около 50 тыс. строк, на малых объёмах разброс p99 заметен.
- C4 и C5 зависят от тайминга (kill через `--kill-after` секунд): если задача завершилась раньше, сценарий считается FAIL с пометкой «не убита посреди батча», а не PASS. C4 требует непустого нового снимка bronze (перед запуском выполнить `bronze_ingest`).
- Контрольная сумма silver считается Spark (`sum(xxhash64(*))` по таблицам `lake.silver.*`), а не ClickHouse: silver лежит в Iceberg/MinIO.
- Живые прогоны не входят в CI.
