# План Волны 2 (S3 + S4): сбор источников, Airflow, DQ, сверка, связывание

> **Статус: утверждён владельцем (2026-12-02), решения по вопросам раздела 4 зафиксированы ниже.** Исполнение идёт подволнами: сначала S3, затем S4.
> Составлен по паттерну `CLAUDE.md` (Архитектор, opus); исполнение: coder-1 и coder-2 на haiku, тестер и критик на opus.

**База:** `main` после Волны 1. Решения Р-1…Р-10 и ADR-001…007, ADR-110 действуют. Контракты `contracts/*.avsc` в волне 2 **не меняются**: все 7 схем уже зарегистрированы.

**Зоны владения** (как в `scipulse_part1_agents_plan.md`, с уточнениями):
- coder-1 владеет ещё `docs/sources.md`.
- coder-2 владеет ещё `platform/etl/`, `platform/dq/`, `platform/airflow/`, `.gitattributes`.
- tester владеет `tests/`, `evals/g1/`, `data/cache/<source>/0*_*` (фикстуры), `scripts/eval_links.py`, `docs/adr/`, `docs/runbook.md`, `docs/benchmarks/`.

## 1. Задачи

| ID | ТЗ | Кто | Цель и файлы | Готово, когда | ч |
|---|---|---|---|---|---|
| C1 | S2-5, S3-3 | c1 | Снимок реестра и планировщик, `--sources`, `--until`, advisory lock. Файлы: `internal/{registry,scheduler,state,runner}/`, `cmd/harvester/` | Новый проект попадает в сбор ≤ 60 с. `paused` пропускается, `priority=1` идёт первым. Демон и `--once` не берут одну пачку одновременно | 8 |
| C2 | S3-4 | c1 | `replay-dlq` и `internal/replay/` (не меньше одного правила, `bad_doi→drop_bad_doi`) | `--dry-run` ничего не пишет и не коммитит. Повторный запуск ничего не публикует | 5 |
| C3 | S4-1 | c1 | `source/inspire.go`, источник пишет `paper.v1` (source=inspire) в `raw.papers.inspire`; `docs/sources.md` | Офлайн-фикстура доходит до silver, битая запись уходит в `dlq.papers` | 4 |
| C4 | S4-2 | c1 | `source/github.go`: снапшот репозитория и релизы. Отдельный subject на тип записи (TopicRecordNameStrategy) в `sink/`, копии схем в `sink/schemas/`. 404 → `dlq.code`, код `http_404` | Ответ 304 не уменьшает бюджет и даёт `harvester_http_requests_total{code="304"}`. ETag лежит в `http_etags` | 6 |
| C5 | S4-4 (Should) | c1 | `source/zenodo.go` → `raw.code.zenodo` | `related_identifiers` и `repo_full_name` заполнены | 3 |
| C6 | S4-3 (Should) | c1 | `source/gharchive.go`: replay `GHARCHIVE_SPEED=60`, `source_hour=YYYY-MM-DD-H`; события фильтруются по репозиториям реестра | Курсор равен последнему часу; `created_at` исходный, `replayed_at=now` | 5 |
| C7 | долг В1 | c1 | m-b: живой кэш в `data/cache/live/<src>/`, офлайн читает только `data/cache/<src>/*` без рекурсии. m-g. JMX-агент в `platform/debezium/` (нужен для `CdcDisconnected`) | `--offline` после онлайн-прогона даёт прежние 3+2+11 | 2 |
| P1 | S3-2 | c2 | `platform/dq/{dq_run.py,thresholds.yaml}`, наборы `silver_papers`, `gold_post`; запись в `lake.ops.dq_results` и CH `ops_dq_results` | На испорченной фикстуре 3 нарушения и код выхода 1 | 6 |
| P2 | S3-3, S3-4, S3-6 | c2 | `platform/airflow/` (Dockerfile, `dags/`), `platform/etl/steps.sh`, `maintenance.py` (теги снапшотов сохраняются), сервисы в compose `airflow-init`, `-scheduler`, `-api-server`, `-dag-processor`; цели Makefile `up-full`, `demo-slice` через `steps.sh` | `airflow dags list-import-errors` пусто; DAG проходит на офлайн-данных; есть строки в `ops_pipeline_runs` | 10 |
| P3 | S3-5 | c2 | `reconcile.py` (проверка и `--repair`), CH `live_papers_1m_repair_stage`, гранты | Удаление 5 минут даёт `loss`; после `--repair` статус `ok` | 5 |
| P4 | S3-6, L6 | c2 | Образ Grafana со встроенным плагином, 4 дашборда §9.3 (без Benchmark), 10 оповещений §9.2, набор представлений `dm_pipeline_health`, job `connect` в Prometheus | `make nuke && make up` поднимает панели и правила без сети | 6 |
| P5 | S4-2…4, m8 | c2 | `bronze_to_silver.py`: Avro-схема выбирается по schema id из заголовка (через SR), таблицы `silver.{repos,releases,code_events,software_records}`; набор DQ `silver_code` | Повторный прогон не меняет число строк; два типа записей в `raw.code.github` разделяются | 6 |
| P6 | S4-5, S4-7 | c2 | `link_entities.py` + `link_rules.py` (R1–R3), набор `silver_links`, `silver_to_gold_impact` v1 (связи, релизы, события, `top_institutions`), `papers_with_code` в trends | Пять пар «проект-месяц» совпадают с ручным подсчётом | 8 |
| P7 | S4-6 | c2 | `backfill_openalex.py` + DAG `backfill_openalex` | Двойной прогон не меняет контрольную сумму; при равном или более раннем `updated_at` запись из API побеждает | 5 |
| T1 | S3-2, S4-5 | t | Фикстуры inspire, github, gharchive, zenodo (тело ответа API как есть); `tests/fixtures/dq/{clean,broken}`; `evals/g1/links_labeled.csv` (`paper_key,repo_full_name,rule,label,note`) | Около 100 пар, по каждому правилу ≥ 20 | 6 |
| T2 | S3-3, S3-8 | t | Тесты из раздела 5, `scripts/eval_links.py` → `docs/benchmarks/links-precision.md`, `docs/runbook.md` (3 сценария §8.6) | Тесты зелёные, precision записан | 10 |

## 2. Контракты (фиксированы)

**harvester**
- Запуск: `harvester [run] [--once] [--offline] [--sources a,b] [--until RFC3339] [--lock-wait 40m]` и `harvester replay-dlq --reason <код> --since <RFC3339> [--dry-run] [--max N]`. Источники: `openalex,arxiv,inspire,github,gharchive,zenodo`.
- Коды выхода: 0 — успех; 1 — любая ошибка, включая лок, не полученный за `--lock-wait`.
- `--until T`: под локом источник пропускается, если `last_success_at ≥ T` в `harvest_cursors`; иначе выполняется один полный проход. В `--offline` флаг игнорируется (R6).
- Лок: `pg_try_advisory_lock(hashtext('harvester:'||source))` на **выделенном** соединении (не из рабочего пула, иначе при источниках > размера пула возможна взаимная блокировка). Держится всю пачку, снимается на том же соединении. Повтор каждые 5 с.
- Снимок реестра: чтение **напрямую, без consumer group** (client id `harvester-registry`), при каждом старте с earliest, смещения не коммитятся. Группа не используется сознательно: два читателя (демон и `--once`) в одной группе разделили бы партиции и получили бы неполный снимок. Пустое значение (tombstone) или `__deleted="true"` удаляет запись. (Исправлено после ревью S3/раунд 1; в ТЗ §5.3 стоит группа `harvester-registry` — это отклонение осознанное.)
- Сигнатуры (по ним пишет тесты tester):
  - `scheduler.Build(snap registry.Snapshot, sources []string) []source.Job`
  - `state.Locker.TryLock(ctx, source) (unlock func(), ok bool, err error)`
  - `replay.Rules map[string]Rule`, где `Rule func(*pipeline.Paper) (applied string, err error)`
- Replay: валидная запись уходит в `original_topic` с `original_key`. Невалидная — в DLQ с `attempt+1` и заполненным `rule_applied`. Коммит смещения только после ack.

**Ключи и subjects** (§3.4): `repo_full_name`, `event_id`, `record_doi`. Subjects: `raw.code.github-org.scipulse.v1.{RepoSnapshot,Release}`, `raw.code.events-value`, `raw.code.zenodo-value`. `project_slug` в событиях нет: Spark берёт его из `v_repos_current`.

**Silver DDL** (§6.3, Iceberg)
- `repos(repo_full_name, project_slug, stars int, forks int, open_issues int, archived boolean, pushed_at ts, snapshot_date date)`, `PARTITIONED BY months(snapshot_date)`, ключ `(repo_full_name, snapshot_date)`.
- `releases(repo_full_name, tag, name, published_at, prerelease, fetched_at)`, ключ `(repo_full_name, tag)`.
- `code_events(event_id, type, repo_full_name, actor_login, created_at, replayed_at)`, `days(created_at)`.
- `software_records(record_doi, concept_doi, version, title, published_at, related_identifiers array<struct<relation,scheme,identifier>>, repo_full_name)`.
- `paper_repo_links` — по §6.3. `paper_repo_links_review` — те же колонки плюс `review_status` (`pending|accepted|rejected`). Существующий статус не перезаписывается.
- Каждый MERGE предваряется дедупом внутри батча (`row_number` по ключу, `updated_at`/`snapshot_at desc`); это урок И1.

**Правила связывания**
- R1: ссылка `github.com/owner/name` в `comments`, `journal_ref`, `abstract`, `links`.
- R2: `related_identifiers` записи Zenodo (doi или arxiv) совпадают с DOI или arXiv id статьи, репозиторий берётся из `repo_full_name` записи.
- R3: название проекта как целое слово в тексте статьи **и** аффилиация автора совпадает с институтом из `v_project_institutions_current`.
- confidence: R1 0.9, R2 0.95, R3 0.5 (R1 и R2 — допущение, см. раздел 4). Связи с confidence ≥ 0.7 идут в `links`, остальные — в `_review`.
- Пересчёт заменой по затронутым `paper_key` (как в ADR-007).
- Функции в `link_rules.py`: `r1_links(papers, repos)`, `r2_links(papers, software)`, `r3_links(papers, projects, insts)` → DataFrame `[paper_key, repo_full_name, rule, confidence, evidence]`; `split_by_threshold(df, 0.7)`.

**DQ**
- Запуск: `dq_run.py --suites s1,s2 --fail-on error|never --run-id --dag-run-id`.
- Чистая функция `run_suite(spark, suite, tables: dict[str, DataFrame], thresholds, prev_rows) -> list[{expectation, severity, success, observed}]`.
- Коды выхода: 0 — успех или только warn; 1 — нарушение уровня error; 2 — инфраструктурная ошибка.
- `silver_code`: уникальность по `(repo_full_name, snapshot_date)`.

**Сверка (reconcile)**
- Запуск: `reconcile.py --window S..E [--tolerance-pct 0] | --repair --hour 'YYYY-MM-DD HH:00'`.
- Чистые функции: `classify(bronze, ch, tol) -> ok|loss|duplicate`, `closed_hours(S, E, max_kafka_ts)` (окно урезается на 15 мин и округляется вниз до часа).
- Сверяются топики `raw.papers.*`. Коды выхода: 0, даже при расхождении (его ловит алерт `ReconMismatch`); 1 — инфраструктурная ошибка.
- Repair в ClickHouse:
  1. `ALTER TABLE live_papers_1m DELETE … SETTINGS mutations_sync=2`.
  2. По одной строке на сообщение bronze в stage `(minute, topic, source)`, где `source` — суффикс топика.
  3. `INSERT … SELECT minute, topic, source, countState(), now64(3) … GROUP BY`.
- Запросы к `ops_reconciliation` — с `FINAL`.

**Airflow**
- DAG и задачи: `scipulse_etl` (11 задач, имена, таймауты и ретраи по §8.2), `iceberg_maintenance`, `backfill_openalex`, `dlq_replay` (задача `replay_dlq`). Пул `spark` на 1 слот создаёт `airflow-init`.
- Задачи — `BashOperator: bash /opt/etl/steps.sh <step> …`. Запуск через `bash`, потому что на Windows теряется бит исполнения.
- Последняя строка stdout каждого шага — `rows_out=<int>`; колбэк пишет `ops_pipeline_runs` под пользователем `spark_writer`.
- Образ: `apache/airflow:3.0.x-python3.11` + JDK 17. Jar-файлы берутся через `COPY --from` образа spark, бинарник harvester — multi-stage сборкой из `services/harvester-go` (только чтение). Docker socket не монтируется (ADR-110). Профили `[full, ml]`.

## 3. Порядок, критический путь, объём

- **S3, параллельно:** C1, C2, C3, C7 ‖ P1, P2, P3, P4 ‖ T1 (фикстуры DQ и источников).
  - P2 пишет задачу `harvest` по контракту из раздела 2, интеграция — после C1.
- **S4:** C4, C5, C6 ‖ P5 (на фикстурах T1), затем P6 после P5 и C3, затем P7 ‖ разметка T1 на живых данных, затем precision в T2.
- **Критический путь:** P1 → P2 (+C1) → P3 (S3-2 → S3-3 → S3-5) → C3/C4 → P5 → P6 → T2 precision (S4-1 → S4-5 → S4-7).
- **Минимум (не режется):** C1, C2, C3, C4, C7; P1, P2, P3, P5, P6; P4 урезанный (lag, доля DLQ, свежесть, `DqFailed`, `ReconMismatch`, `HarvesterDown`); T1, T2. Это около 45 ч у coder-2 — его участок самый узкий.
- **Желательно:** C5 Zenodo (без него R2 = n/a), P7 на одном месяце, P4 полностью.
- **Режем, по §10.10:** S3-7 OpenLineage/Marquez → Could (заодно экономит 0.64 ГБ); C6 GH Archive → S6; S4-8 ноутбук → S6.

## 4. Риски и вопросы к владельцу

**Ловушки Волны 1 и что делать:**
- **CRLF.** Добавить в `.gitattributes` `*.gz binary` и `*.jsonl eol=lf`; новые `.sh` и DAG проверять с Windows-клона.
- **Образы и сеть сборки.** Первым шагом P2/P4 на стенде владельца выполнить `docker pull apache/airflow:3.0.x` и `grafana`. Сборка (apt JDK, pip GE) идёт только там: в песочнице у сборки нет сети.
- **Память.** Профиль `full` ≈ 13.3 ГБ при потолке 15 ГБ. В `full` не запускать loadgen, Marquez и одноразовый `spark`. У Docker Desktop нужен `.wslconfig memory ≥ 14GB`.
- **JDBC и Array.** Массивы читать и писать через HTTP JSONEachRow (`ch_insert_json`) или `arrayStringConcat` в запросе.
- **MERGE на повторах.** Дедуп до MERGE (см. раздел 2).
- **Advisory lock.** Лок привязан к соединению, а не к пулу (см. раздел 2).
- **OpenAlex.** Бэкфилл идёт из CC0-снапшота S3 (без ключа), API для этого не нужен. Он же обновляет `cited_by_count` (R4).
- **Живой кэш** лежит отдельно от фикстур (C7).
- **Spark-тесты.** Одна сессия на процесс: тесты tester лежат в `tests/spark/` (conftest переиспользует фикстуру через importlib). `make test` запускает `pytest platform/spark` и `pytest tests` отдельными процессами.
- **Great Expectations 1.x тяжёлый.** Если интеграция GE с PySpark (GE поверх Spark) блокирует больше 2 ч, нужен запасной вариант на чистом PySpark с тем же форматом результата.
- **Имена метрик.** В §5.5 и §9.1 они расходятся; используем `harvester_last_success_timestamp_seconds`.

**Решения владельца (2026-12-02), приняты рекомендации Оркестратора:**
1. **`GITHUB_TOKEN`:** да, один read-only токен без прав (лимит 5000 запросов/ч; 304 по ETag лимит не тратит). Токен только в `.env`.
2. **Разметка:** кандидатов подбирают правила R1–R3, владелец ставит «верно/неверно» на ~100 парах (около часа). Заранее на стенде владельца запускается живой сбор arXiv и INSPIRE по hep-ex на 2–3 дня.
3. **Уверенность:** R1 = 0,9, R2 = 0,95 (R3 = 0,5 по Р-10). Витрина v1 считает **только связи ≥ 0,7**; `_review` в витрину не идёт.
4. **Бэкфилл OpenAlex:** один месяц, фильтр hep-ex, до 1–2 ГБ, `data/backfill/` (в `.gitignore`).
5. **DQ:** начинаем с **чистого PySpark** с тем же форматом результата; Great Expectations оставляем опцией (дополнение к ADR-005 пишет tester).
6. **GH Archive (C6):** переносится в **S6**.
7. **INSPIRE:** 1 запрос в секунду (`docs/sources.md`).

**Исходные вопросы (для истории):**
1. Будет ли read-only `GITHUB_TOKEN` в `.env`?
2. Кто размечает ~100 пар и на каких данных? Нужен онлайн-сбор arXiv/INSPIRE hep-ex на стенде владельца хотя бы за несколько дней.
3. Подтвердить confidence R1 = 0.9 и R2 = 0.95. Считает ли gold v1 только связи ≥ 0.7 или ещё и `project_slugs` по ADR-007?
4. Какой срез снапшота OpenAlex (месяц и фильтр), где он лежит (`data/backfill/`), сколько свободного диска?
5. Можно ли при проблемах заменить GE на PySpark (дополнение к ADR-005)?
6. Сколько часов GH Archive качать, или сразу переносим в S6?
7. Задержки INSPIRE для `docs/sources.md`: предлагаем 1 запрос/с.

## 5. Сценарии для тестера

**Без Docker** (`go test`, `pytest`; pyspark, airflow и GE ставятся в venv):
- Планировщик: порядок по priority, `paused` пропускается, удалённый проект исчезает.
- Лок через фейк `Locker`: второй держатель пропускает пачку; `--until` при `last_success_at ≥ T` — проход пропускается.
- ETag через httptest: на 304 бюджет не меняется, метрика `code="304"` растёт.
- Мапперы на golden-файлах для 4 новых источников; 404 → `dlq.code` с кодом `http_404`.
- Правила replay: `--dry-run` ничего не публикует.
- DQ: чистая фикстура зелёная; испорченная даёт ровно 3 нарушения и код 1.
- `classify` и `closed_hours`: граница 15 минут, `tol=0`, знак расхождения.
- R1–R3 на мини-DataFrame: пустой `arxiv_id` не склеивает, `root-cause` не срабатывает; R3 < 0.7 уходит в `_review`.
- Схема по schema id: оба типа записей `raw.code.github`; повторный батч не даёт дублей.
- Импорт DAG: нет циклов, все Spark-задачи в пуле `spark`, у `dq_silver` `retries=0`.
- Precision по каждому правилу на `links_labeled.csv`.

**Только на стенде владельца:**
- `make nuke && make up-full`, без OOM.
- Красный `dq_silver`: `gold_*` получают `upstream_failed`, `v_mart_freshness` не меняется.
- `ALTER DELETE` 5 минут → `loss` и алерт → `--repair` → `ok`.
- Двойной `airflow backfill create … --reprocess-behavior completed`: `groupBitXor(cityHash64(...))` в `dm_research_trends` не меняется. То же для двойного `backfill_openalex`.
- `replay-dlq` дважды: число строк в silver не меняется.
- Демон и задача `harvest` одновременно: дублей пачек нет (смещения топика против `harvester_valid_total`).
- Остановка harvester → `HarvesterDown`.
- Новый проект в реестре собирается ≤ 60 с.

### Критичные файлы для реализации
- `services/harvester-go/cmd/harvester/main.go`
- `services/harvester-go/internal/runner/runner.go`
- `platform/spark/bronze_to_silver.py`
- `platform/clickhouse/00_users.sql` (и `01_tables.sql`)
- `docker-compose.yml`
