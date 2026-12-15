# Волна 2 / S3, раунд 1: отчёт тестера

Проверены коммиты `064b51b` (coder-1: harvester-go, registry/scheduler/lock/`--until`/живой кэш) и `1558fe1`
(coder-2: `platform/dq/dq_run.py`, `platform/spark/reconcile.py`). Тесты написаны по контрактам плана
(`docs/plans/wave2-plan.md`, разделы 2 и 5), тесты кодеров не копировались. Код реализации не менялся.

## Итог

**Всё зелёное, блокирующих падений нет.** Все выводы ниже — по реальным запускам (`set -o pipefail`, код выхода).

| Проверка | Команда | Результат |
| --- | --- | --- |
| Все тесты `tests/` (системный python, без pyspark) | `python3 -m pytest tests -q` | 71 passed, 3 skipped, rc=0 (Spark-тесты пропущены корректно) |
| Spark-тесты тестера | `ICEBERG_JAR=/tmp/iceberg.jar <venv>/python -m pytest tests/spark -q` | 42 passed, rc=0 |
| Как в `make test` (один процесс) | `<venv>/python -m pytest -q platform/spark tests` | 156 passed, 1 skipped, rc=0 |
| Go vet | `GOWORK=off go vet ./...` (harvester-go) | rc=0 |
| Go тесты | `GOWORK=off go test -race -count=1 ./...` | все пакеты ok, rc=0 |
| gofmt | `gofmt -l .` (harvester-go) и шаблоны проб тестера | пусто |

## Новые файлы тестера

- `tests/spark/conftest.py` — общая Spark-сессия: переиспользует активную (`getActiveSession`), иначе строит с той же
  конфигурацией, что `platform/spark/conftest.py`; пропуск без pyspark или jar. Добавляет `platform/spark`, `platform/dq` в `sys.path`.
- `tests/spark/test_dq_contract.py` (16 тестов) — свои фикстуры silver.papers по полной схеме Iceberg.
- `tests/spark/test_reconcile_contract.py` (26 тестов) — `classify`, `closed_hours`.
- `tests/test_harvester_cli_contract.py` (20 тестов) — чёрный ящик собранного бинарника.
- `tests/test_harvester_contract_probes.py` + `tests/go_probes/scheduler_contract_probe_test.go.tmpl`,
  `tests/go_probes/runner_lock_until_probe_test.go.tmpl` (8 проб, `go test -race -overlay`, в `services/` ничего не пишется).

## Что покрыто

**DQ (coder-2):** формат результата `{expectation, severity, success, observed}`; чистая фикстура — 0 нарушений;
испорченная (неверный DOI, отрицательные цитирования, дата 1985) — ровно 3 нарушения уровня error; дубль ключа и NULL title
ловятся; `published_at_min` и `row_count_max_change_pct` берутся из переданных порогов (смена порога меняет результат),
граница изменения числа строк включительная (50% при пороге 50 — ок, при 49 — нарушение); в `thresholds.yaml` есть
нужные ключи. CLI (`main`, I/O подменён monkeypatch, сессия не останавливается): чистая → 0, испорченная → 1 и 3 FAIL
в записанных результатах, `--fail-on never` → 0, только warn (`gold_post`) → 0, исключение при чтении таблицы → 2,
неизвестный набор → ошибка argparse; `run_id`/`dag_run_id` попадают в результаты. Запись в Iceberg
`lake.ops.dq_results` (ClickHouse подменён) — строка читается обратно, в CH уходит `ops_dq_results`.

**Сверка (coder-2):** `classify` при `tol=0` (точное совпадение, 0/0, знак: меньше в CH — `loss`, больше — `duplicate`),
граница допуска в процентах от bronze (ровно на границе — `ok`, на 1 за ней — по знаку); `closed_hours`: срез на 15 мин и
округление вниз (12:20 → до 12:00; 12:15 ровно → час 11 закрыт; 12:14:59 → не закрыт), ограничение концом окна, конец
окна не на часе, пустое окно (`None`, max_kafka_ts раньше начала и внутри первого незакрытого часа), часы целые и подряд.

**harvester (coder-1):** планировщик — порядок по priority, `paused` пропускается, удалённый проект (tombstone и
`__deleted="true"` через `registry.Store.Apply`) исчезает, последняя версия (`paused`) убирает задание, задания только для
включённых источников. Лок (фейк `MemoryLocker`): чужой держатель → `RunOnce` с ошибкой за время `LockWait`, пачка не
запускается; после освобождения проходит и лок снимается; лок одного источника не блокирует другой. `--until`: нет
курсора / старше T → проход; `last_success_at == T` и новее → пропуск; `Offline` → проход. CLI: неизвестный источник
(`foo`, `openalex,foo`, `OpenAlex`, `arxiv,,bogus`) и пустой `--sources` → 1; шесть имён из контракта проходят валидацию;
`--until` не RFC3339 (`yesterday`, `2026-12-01`, без зоны) → ≠0; `--offline --until` (в т.ч. с `+03:00`) источник не
пропускает; неверный `--lock-wait`, неизвестная подкоманда, онлайн без БД состояния → 1.

## Падения

Нет.

## Замечания (не падения, для оркестратора)

1. **Важно, отклонение от контракта (coder-1).** План: снимок реестра читается группой `harvester-registry`. Реализация
   (`internal/registry/reader.go`) читает без группы, с фиксированным client id (обоснование в коммите: две копии в одной
   группе делят партиции). Технически разумно, но контракт нужно поправить решением оркестратора/владельца.
2. **Мелочь (coder-1).** `--offline --until <мусор>` даёт код 1: `parseUntil` в `cmd/harvester/main.go` вызывается до учёта
   `--offline`. Контракт говорит «игнорируется»; проверено только для корректного RFC3339. Нужно ли игнорировать и
   невалидное значение — уточнить.
3. **Мелочь (coder-2).** Единица `tol` в `classify` в контракте не названа; тесты исходят из процентов (как `--tolerance-pct`).
   Сигнатура `run_suite` расширена необязательным `today` и принимает весь словарь порогов — совместимо с контрактом.
4. **Мелочь (план/Makefile).** План (раздел 4): `make test` запускает `pytest platform/spark` и `pytest tests` отдельно;
   `Makefile` запускает их одним процессом. Сейчас это работает (156 passed), но расходится с планом.

## Не покрыто

- Postgres advisory lock (`PostgresLocker`), чтение реестра из Kafka/Schema Registry, `--repair` и `--window` со
  ClickHouse, запись в CH — нужен стенд/Docker (раздел 5, «только на стенде владельца»).
- C7 (живой кэш отдельно) чёрным ящиком не проверен: без Kafka не видно, какие файлы прочитаны; есть юнит-тест coder-1.
