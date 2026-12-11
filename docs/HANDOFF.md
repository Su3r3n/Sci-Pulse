# Записка для передачи работы: Волна 1 закрыта, Волна 2 идёт (S3, раунд 1 готов)

Файл для новой сессии Claude (и для людей). Читать вместе с `CLAUDE.md` (паттерн агентов), `README.md`,
`scipulse_part1_agents_plan.md`, `docs/plans/wave2-plan.md` (утверждённый план Волны 2) и `docs/reviews/wave2-s3-round*.md`.

## 1. Где мы

- **Волна 1 (S0–S2) слита в `main`** (PR #5, merge-коммит `6822496`) и проверена **вживую** на Windows + Docker Desktop
  (стек с нуля → сид → CDC → офлайн-сбор → bronze → silver → привязка → витрины → Grafana). Приёмка: принято с замечаниями.
- **Волна 2 (S3+S4)**: план **утверждён владельцем 2026-12-02** (`docs/plans/wave2-plan.md`, решения по 7 вопросам внутри).
  Работа идёт подволнами, всё пока **в ветке `claude/upbeat-goodall-bw07ld`, не в `main`** (PR по Волне 2 ещё не создан;
  создавать и сливать только по явной команде владельца).
- **S3, раунд 1 закончен** (прошёл 2 из 3 кругов правок, критик: принять с замечаниями, блокеров нет):
  - coder-1: снимок реестра из CDC + планировщик (`internal/registry`, `internal/scheduler`), блокировки по источнику на
    выделенном пуле (`internal/state/lock.go`), флаги `--sources/--until/--lock-wait`, живой кэш в `data/cache/live/`,
    `CatchUp` через `Metadata`+`ListOffsets` (не возвращает пустой снимок молча).
  - coder-2: `platform/dq/dq_run.py` (чистый PySpark, наборы `silver_papers`/`gold_post`, база из успешного прогона, lookback 24 ч,
    `--accept-row-count --approved-by`), `platform/spark/reconcile.py` (`--window`, `--repair` с закрытостью часа по каждому топику).
  - тестер: независимые тесты (`tests/spark`, `tests/test_harvester_*`), ADR-005 (дополнение), `docs/runbook.md`.
  - Проверено запусками: `tests/` 71, `platform/spark` 63, `tests/spark` 64, режим `make test` 198 passed, Go 10 пакетов `-race`.
- **Дальше (по плану, ещё не начато):** P2 Airflow (образ, DAG `scipulse_etl`, `steps.sh`, `maintenance`), P4 Grafana (дашборды, алерты,
  плагин внутри образа, JMX-агент Debezium), C3 INSPIRE; затем S4: C4 GitHub, P5 (`from_avro` по schema id, таблицы кода), P6 связывание R1–R3, P7 бэкфилл OpenAlex.
  GH Archive (C6) перенесён в S6.

## 2. Открытые пункты (не блокируют)

| Пункт | Суть | Где / владелец |
| --- | --- | --- |
| m8 | `from_avro` читает фиксированной схемой `paper.v1`, а не writer-схемой из Schema Registry (закрывается в P5) | `platform/spark/bronze_to_silver.py`, coder-2 |
| MERGE `OR` | условие `ON ... OR doi OR arxiv_id` может упереться в проверку кардинальности, если дубли уже есть в silver | там же |
| L6 | Grafana ставит плагин из интернета; без сети перезапускается (закрывается в P4: образ со встроенным плагином) | `docker-compose.yml`, coder-2 |
| CONSTRAINTS | `grafana_ro` с `readonly=2` может снимать лимиты запроса; нужен профиль с `CONSTRAINTS` | `platform/clickhouse/00_users.sql` |
| MinIO | образ `bitnamilegacy/minio` архивный; к релизу выбрать другое S3-хранилище и записать ADR | `docker-compose.yml` |
| S3-M1 | хвостовой tombstone или маркер транзакции в компактной теме удержит `CatchUp` до лимита (сейчас Debezium в режиме `rewrite` их не пишет) | `internal/registry/reader.go`, coder-1 |
| S3-M2 | в `--repair` bronze читается трижды без закреплённого снапшота (узкое окно задвоения) | `reconcile.py`, coder-2 |
| S3-M3 | `--accept-row-count` принимает и падение числа строк; ограничить ростом | `dq_run.py`, coder-2 |
| S3-M6/M7 | `check_repair_allowed` вызывается только тестами; основной пул pgx без ограничения | coder-2 / coder-1 |
| C2-I1 | `replay-dlq`: если брокер недоступен, цикл `PollFetches` крутится вечно (franz-go ретраит, таймаут 5 с глотается). Нужен общий idle-дедлайн (≈60 с без прогресса) с ошибкой «no progress» | `internal/replay/replay.go`, coder-1 |
| C2-I2 | Идемпотентность повтора `replay-dlq` действует только при том же `--since` (группа включает `--since`); at-least-once при сбое между публикацией и коммитом. Записать в runbook; `--reason` не валидируется в CLI | `docs/runbook.md` (tester), `cmd/harvester/main.go` |
| P2-I1 | `check_sources:<src>` с `skipped` дублируются при повторе задачи; `GITHUB_TOKEN`, `MINIO_ROOT_PASSWORD`, `HARVESTER_DB_DSN` отдаются и api-server, и dag-processor (нужны только scheduler); Fernet-ключ и JWT-secret по умолчанию публичные (сменить вне dev) | `platform/airflow`, `docker-compose.yml`, coder-2 |
| Тесты Spark в песочнице | нужны `ICEBERG_JAR`, `PYSPARK_PYTHON` и `PYSPARK_DRIVER_PYTHON` на python из venv, иначе `PYTHON_VERSION_MISMATCH` | среда |
| Отложено в минимуме | алерты SourceStale, NoNewPapers, CdcDisconnected, EtlRunFailed; дашборды research-trends, hep-software-impact, live-activity | `platform/grafana`, coder-2 |
| P6-I1 | `whole_word` (Java regex, без UNICODE) и `keyword_in_text` (Python) могут расходиться на не-ASCII (Zürich, кириллица); R3 делает `crossJoin` статьи на проект (для текущего объёма ок) | `platform/spark/link_rules.py`, coder-2 |
| P6-I2 | `main()` у `link_entities` (чтение реестра из CH, `rows_out`) не покрыт тестом: нужен JDBC к ClickHouse; проверить на стенде | `platform/spark/link_entities.py` |
| S4-live | не проверено живьём: GitHub и Zenodo API (`related.identifier`, поле `relation`), Schema Registry, `bronze_to_silver` по новым топикам, запросы к CH и `DROP PARTITION` в gold v1, `groupBitXor(cityHash64(...))` | стенд владельца (H2, H3) |
| P7-I1 | `backfill_openalex.py`: пустой `--snapshot-path ""` разрешается в сам корень `BACKFILL_ROOT` и джоба обходит всю папку (из DAG недостижимо, через `steps.sh` возможно) — отклонять с кодом 2 | `platform/spark/backfill_openalex.py`, coder-2 |
| P7-I2 | счётчики `bad` и `lines` — аккумуляторы Spark; при повторном выполнении задачи могут посчитаться дважды, порог 1% тогда неточен — записать в runbook | `docs/runbook.md` (tester) |
| P7-live | не проверено живьём: снапшот OpenAlex (идентификаторы hep-ex в `topics.id` / `primary_topic.id` / `concepts.id`, месяц по `publication_date` или `updated_date`), двойной прогон на Iceberg, сумма в `dm_research_trends`, `row_count_change` после бэкфилла (параметр `approved_by`) | стенд владельца (H4) |
| Допущения | порог роста числа строк 50% и lookback 24 ч придумал кодер: владелец должен подтвердить | `thresholds.yaml` |

**Не проверено живьём (нужен стенд владельца):** `CatchUp` на настоящей компактной теме, блокировки на реальном Postgres с шестью источниками,
`ENV TZ=UTC` в образе Spark (образ не собирался), `dq_run` целиком на Iceberg с `MERGE`, команды PowerShell из `docs/runbook.md`,
форма ключа и значения Debezium (`{id}`, `__deleted`) для снимка реестра. Владельцу нужно один раз перенести старые файлы
`data/cache/<src>/*.json.gz` в `data/cache/live/<src>/` или удалить (см. runbook).

## 3. Как запускать и проверять

Всё описано в `README.md` («Quick start», «How to verify Wave 1»). Кратко: `cp .env.example .env`,
`docker compose --profile core up -d --build --wait`, сид через `docker run ... python:3.12-alpine`, Spark-джобы через
`docker compose --profile core --profile spark run --rm spark /opt/spark/bin/spark-submit --master "local[*]" ...`.
`make` на Windows нет: все цели раскрыты в команды `docker compose`.

## 4. Ловушки среды (на них уже наступали)

- **Windows и CRLF.** Bash-скрипты, монтируемые в контейнеры, ломаются от `\r`. Защита: `.gitattributes` (LF) и CR-безопасный
  `scripts/init_registry.sh`. Если файлы клонированы с CRLF: `git config core.autocrlf false`, затем пересоздать дерево.
- **Образы.** `minio/minio` и `quay.io` недоступны (Docker Hub / 401). Проверять доступность образа **до** того, как вписывать его в compose.
- **Память.** Лимиты `mem_limit` в compose реальны (OOM убивает контейнер: `docker inspect ... OOMKilled`). Профиль `full` (Airflow) на 15 ГБ
  ограничен; `--offline` читает **все** файлы `data/cache/<источник>`, поэтому живой кэш рядом с фикстурами раздувает память.
- **Spark + ClickHouse.** Spark JDBC не пишет `Array` и не читает схему таблицы с `Array`: витрины с массивами пишутся через HTTP `JSONEachRow`
  (`common.ch_insert_json`). Первый запуск `MERGE` в пустую таблицу **не проверяет ветку `WHEN MATCHED`**: всегда тестировать повторный прогон.
- **OpenAlex, бесплатный план.** Сортировка/фильтр по дате обновления дают 403; инкремент идёт по дате публикации с верхней границей «сегодня» (ADR-006).
- **Grafana.** Пользователь на чтение должен быть `readonly=2`, иначе плагин падает с `code 164` (`max_execution_time`).
- **Тесты Spark** делят одну сессию через `platform/spark/conftest.py`; тест с Iceberg пропускается без jar (`ICEBERG_JAR` или `/opt/spark/jars`).
- **Airflow** по ADR-110: свой образ со `spark-submit --master local[*]`, **без** монтирования Docker-сокета.

## 5. Договорённости по работе (из этой сессии)

- **Паттерн агентов** — `CLAUDE.md`: Оркестратор → Архитектор (план, ждёт подтверждения) → Кодер 1/2 параллельно → Тестер → правки (**не больше 3 кругов**) → Критик → итог.
  Мелкие правки (1–2 файла) делает оркестратор сам, без агентов.
- **Модели:** кодеры на **haiku** (в плане они называются «Hydrogen»), тестер и критик/архитектор на **opus** («Argon»).
- **Зоны владения папками** — в `scipulse_part1_agents_plan.md`; кодеры не правят чужое, тестер не правит бизнес-код (только репорт).
- **Коммиты:** подробные сообщения (что и почему, чтобы на GitHub было видно суть), строки `Co-Authored-By` и `Claude-Session` в конце.
  Пуш в ветку `claude/upbeat-goodall-bw07ld`; PR и слияние **только по явной команде владельца**.
- **Проверка:** никакого «зелёного» без реального запуска. Хвост лога (`Select-Object -Last N`) **не** результат: у Spark он одинаков для успеха
  и падения. Смотреть строку итога (`Merged…`, `Inserted…`, `Replaced…`) или код выхода. В скриптах проверок использовать `set -o pipefail`
  и не пушить, пока тесты не зелёные.
- **Живые проверки** делает владелец на своём Docker Desktop (в песочнице Docker Hub доступен, но `quay.io` и `api.openalex.org` закрыты, а
  `docker build` без сети). Агентам: готовить команды для PowerShell, просить последние строки именно итога и код выхода.

## 6. Среда песочницы (если работать в облаке)

- Docker-демон не запущен по умолчанию: `(dockerd >/tmp/dockerd.log 2>&1 &); sleep 8`.
- PySpark и Iceberg-jar не установлены: venv с `pyspark==3.5.3`, jar с `repo1.maven.org` (`iceberg-spark-runtime-3.5_2.12-1.6.1.jar`,
  `clickhouse-jdbc-0.7.1-all.jar`) качаются, локальный ClickHouse поднимается контейнером (`-e CLICKHOUSE_SKIP_USER_SETUP=1`).
- Воспроизводить найденное локально **до** правки (это дважды спасло от неверных выводов).

## 7. Следующий шаг

1. Прочитать `docs/plans/wave2-plan.md` (раздел 1: задачи P2, P4, C3 следующим раундом S3) и `docs/reviews/wave2-s3-round2-review.md`.
2. Запустить исполнителей по паттерну `CLAUDE.md`: coder-1 (C3 INSPIRE) и coder-2 (P2 Airflow, P4 Grafana) параллельно на haiku; затем тестер
   и критик на opus; не больше трёх кругов правок на раунд.
3. P2/P4 строят образы: **до** написания Dockerfile проверить на стенде владельца `docker pull` базовых образов (Airflow, Grafana); память профиля `full` ≈ 13,3 ГБ при потолке 15 ГБ.
4. По готовности S3 попросить владельца живую проверку (сценарии «только на стенде владельца» в плане, раздел 5), затем S4.
5. Когда владелец скажет: создать PR из ветки `claude/upbeat-goodall-bw07ld` в `main` (описание: суть Волны 2/S3, как для PR #5) и слить.
