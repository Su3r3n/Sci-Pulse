# S3, раунд 2 (задачи C3, P2, P4, M3, M6): спецификация для исполнителей

Архитектор (opus), 2026-12-07. Основа: `docs/plans/wave2-plan.md` (разделы 1–2), ТЗ §5.2, §8.1–8.5, §9.1–9.5, ревью `wave2-s3-round2-review.md` (M3, M6).
Пометка **[А]** означает решение архитектора: в ТЗ этого нет. Его можно оспорить у оркестратора, но кодеры между собой его не меняют.

## 1. Задачи

**C3, coder-1. Источник INSPIRE.**
- Файлы: `internal/source/inspire.go` (новый), `internal/pipeline/mapper.go` (ветка `case "inspire"`; можно вынести в новый `mapper_inspire.go`), `internal/pipeline/pipeline.go` (`rawRecordKey`: id без изменений), `cmd/harvester/main.go` (`buildSources`, env, по умолчанию `--sources=openalex,arxiv,inspire` **[А]**), `docs/sources.md` (новый).
- Запрос: `GET {INSPIRE_BASE_URL=https://inspirehep.net/api}/literature?q=<q>&size=<INSPIRE_PAGE_SIZE=25; было 100, но страница из 100 записей со списками авторов коллабораций доходила до 32 МБ и harvester (128m) падал по OOM, H3 2026-12-15>&fields=<список>`, страницы идут по `links.next`. Для проекта `q = ("kw1" or "kw2" …)` только из Keywords (решение владельца 2026-12-15: Topics как фразы по полному тексту давали ~6000 записей в неделю; проект без Keywords задачи INSPIRE не получает). Для общей задачи (Project пуст) `q = INSPIRE_DEFAULT_QUERY` (по умолчанию `primarch hep-ex` **[А]**, синтаксис проверяется на живом API). Если есть курсор, добавляется `and du >= YYYY-MM-DD`. Без курсора берётся `now - INSPIRE_INITIAL_LOOKBACK` (ВОПРОС 1).
- Темп: `ratelimit.NewIntervalLimiter(1s, 1)`, задержку можно увеличить через `INSPIRE_POLITE_DELAY`, но не уменьшить ниже 1 с. На 429 и 503 повтор с `Retry-After`, не больше 5 раз, как в arXiv. Другие коды не 2xx и `hits.total > 10000` (лимит глубокой пагинации) дают `sendFatal`, курсор не двигается.
- `RawRecord`: `Body` содержит один hit целиком, `ID = control_number`, `Cursor = hit.updated`. `OrderedCursor() = false`.
- Офлайн: файлы `data/cache/inspire/NN_*.json`, каждый файл — страница ответа API как есть. Нечитаемая страница даёт одну запись с `ParseError`, как в OpenAlex.
- Маппинг в `paper.v1`: `source=inspire`; `source_id=control_number`; `doi=dois[0].value` (нормализуется); `arxiv_id=arxiv_eprints[0].value`; `title=titles[0].title`; `abstract=abstracts[0].value`; `comments` — `public_notes[].value` через «; » **[А]**; `journal_ref` — `"{journal_title} {journal_volume} ({year}) {page_start|artid}"` из `publication_info[0]`, null без `journal_title` **[А]**; `authors[]`: `full_name`, ORCID из `ids[schema=ORCID]`, `affiliations[].value`; `topics=inspire_categories[].term`; `published_at=earliest_date` (вид `YYYY[-MM[-DD]]`, недостающие части дополняются `01`); `updated_at=hit.updated`; `cited_by_count=citation_count`; `links`: landing `https://inspirehep.net/literature/<cn>`, abs и pdf arXiv, GitHub через существующий `githubURLRegex` с kind `code`, прочие `urls[]` с kind `other`. Ключ Kafka: `doi`, иначе `inspire:<cn>`.
- Готово, когда: `go test -race ./...` зелёный; `harvester --once --offline --sources inspire` пишет валидные записи в `raw.papers.inspire`, а невалидные и битые — в `dlq.papers` с правильным `reason`; метрики с `source="inspire"`; в `docs/sources.md` есть таблица по каждому источнику (endpoint, темп, повторы, курсор, env).

**M3, coder-2.** В `platform/dq/dq_run.py` сигнатура `accept_row_count(results, approved_by) -> list` не меняется. Подтверждение принимается, только если `rows > prev` (числа берутся из `observed` вида `rows=N prev=M`). Если `rows < prev`, запись остаётся `success=False`, а к `observed` добавляется ` accept_refused=row_count_decreased approved_by=<кто>`. Код выхода тогда обычный: 1 при `--fail-on error`. Если `prev=none` или `rows == prev`, проверка и так проходит, и запись не меняется. Готово, когда `pytest platform/spark` зелёный.

**M6, coder-2.** В `platform/spark/reconcile.py` функция `_repair` первым действием вызывает `check_repair_allowed(hour, _max_kafka_ts(spark))`, до любого чтения stage и до запросов к CH, а затем уже `check_repair_topics`. `--repair` открытого часа или пустого bronze завершается кодом 1, в CH ничего не меняется.

**P2, coder-2. Airflow.** Файлы: `platform/airflow/{Dockerfile, Dockerfile.dockerignore, dags/*.py, dags/.airflowignore, dags/scipulse_lib/*.py}`, `platform/etl/steps.sh`, `platform/spark/maintenance.py` (лежит рядом с `common.py` ради импорта **[А]**), строки `rows_out=` в своих Spark-джобах, `docker-compose.yml`, `.env.example` (`AIRFLOW_IMAGE=apache/airflow:3.0.6-python3.11`), `Makefile`.
- Образ: `FROM ${SPARK_IMAGE:-scipulse/spark:3.5.3} AS spark`, затем `FROM golang:1.26-alpine AS hb` (сборка `./cmd/harvester`, как в `services/harvester-go/Dockerfile`), затем `FROM apache/airflow:3.0.6-python3.11`: установка `openjdk-17-jre-headless`, `COPY --from=spark /opt/spark /opt/spark`, `COPY --from=hb /out/harvester /usr/local/bin/harvester`, `ENV SPARK_HOME=/opt/spark TZ=UTC PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-*-src.zip` (точное имя zip подставить). Контекст сборки — корень репозитория, лишнее отсекает `Dockerfile.dockerignore`. У сервиса `spark` в compose появляется `image: scipulse/spark:3.5.3`.
- Compose: сервисы `airflow-init` (`db migrate`, `airflow pools set spark 1 …`, файл паролей SimpleAuthManager из `AIRFLOW_ADMIN_USER/PASSWORD` **[А]**), `airflow-scheduler` (3584m, LocalExecutor, `parallelism=4`), `airflow-api-server` (768m, `127.0.0.1:8089:8080`, health `/api/v2/monitor/health`), `airflow-dag-processor` (384m, `airflow jobs check --job-type DagProcessorJob --local`). У всех `profiles: ["full","ml"]`, без Docker-сокета. Переменные Spark и CH берутся через YAML-якорь, общий с `spark`. Также `HARVESTER_DB_DSN`, `KAFKA_BROKERS`, `SCHEMA_REGISTRY_URL`, `HARVESTER_MODE`, `HARVESTER_METRICS_ADDR=:18082`, `HARVESTER_CACHE_DIR=/opt/airflow/data/cache`. Монтирования: `./platform/airflow/dags:/opt/airflow/dags:ro`, `./platform/etl:/opt/etl:ro`, `./platform/spark:/opt/spark/jobs:ro`, `./platform/dq:/opt/spark/dq:ro`, `./data/cache:/opt/airflow/data/cache`. Те же `/opt/etl` и `/opt/spark/dq` монтируются и в `spark`.
- Makefile: `up-full` сначала выполняет `$(COMPOSE) --profile spark build spark`, затем `--profile core --profile full up -d --build --wait`. `demo-slice` по очереди запускает `run --rm --entrypoint bash spark /opt/etl/steps.sh <step>` для шагов `bronze_ingest bronze_to_silver enrich_projects link_entities dq_silver gold_trends gold_impact dq_gold`.
- Готово, когда: `python -c "import ast"` по всем DAG и `bash -n steps.sh` проходят. На стенде владельца: `airflow dags list-import-errors` пуст, ручной запуск `scipulse_etl` на офлайн-данных зелёный, в `ops_pipeline_runs` 11 строк `success` с одним `run_id`.

**P4, coder-2. Grafana.** Файлы: `platform/grafana/Dockerfile`, `platform/grafana/dashboards/*.json`, `platform/grafana/provisioning/{dashboards/dashboards.yml, alerting/rules.yml}`, `platform/clickhouse/{03_views.sql,00_users.sql}` (3 представления и гранты), `platform/prometheus/prometheus.yml`, блок `grafana` в compose.
- Образ: `ARG BASE_IMAGE=grafana/grafana:11.3.0`, `ARG CH_PLUGIN_VERSION=<закрепить>`, `ENV GF_PATHS_PLUGINS=/var/lib/grafana-plugins` (вне тома `grafana_data`, иначе старый том перекроет плагин), `RUN grafana cli --pluginsDir /var/lib/grafana-plugins plugins install grafana-clickhouse-datasource ${CH_PLUGIN_VERSION}`. В compose: `build:` + `image: scipulse/grafana:11.3.0`; `GF_INSTALL_PLUGINS` убрать; добавить `GF_PLUGINS_PREINSTALL_DISABLED=true`, `GF_ANALYTICS_CHECK_FOR_UPDATES=false`, `GF_ANALYTICS_CHECK_FOR_PLUGIN_UPDATES=false`, `GF_ANALYTICS_REPORTING_ENABLED=false`.
- Готово, когда: `docker run --network none scipulse/grafana:11.3.0` поднимается, а `/api/plugins/grafana-clickhouse-datasource/settings` отвечает 200; `make nuke && make up` показывает 4 дашборда и 10 правил; Prometheus видит target `connect` в состоянии UP.
- **JMX-агент Debezium**: `platform/debezium/{Dockerfile, jmx-exporter.yml}`. Папка в зоне coder-1, и в плане это C7. Рекомендация: делает coder-1, у него в раунде только C3. Если оркестратор оставит это за coder-2, нужно явное разрешение на два файла. Сначала у владельца проверить: `docker run --rm --entrypoint sh debezium/connect:2.7.3.Final -c 'ls /kafka; grep -n "KAFKA_OPTS\|JMX" /docker-entrypoint.sh'`. Если экспортёра в образе нет, jar `io.prometheus.jmx:jmx_prometheus_javaagent:1.0.1` кладётся в `/kafka/jmx/`, а в Dockerfile задаётся `ENV KAFKA_OPTS="-javaagent:/kafka/jmx/jmx_prometheus_javaagent.jar=9404:/kafka/jmx/jmx-exporter.yml"`. Compose при этом не меняется.

## 2. Контракты

**steps.sh.** Вызов: `bash /opt/etl/steps.sh <step> [args…]`, у каждого шага своя функция `step_<step>`. Шаги: `harvest bronze_ingest bronze_to_silver enrich_projects link_entities dq_silver gold_trends gold_impact dq_gold reconcile maintenance_rewrite maintenance_expire maintenance_orphans backfill_openalex replay_dlq`.
- Скрипт начинается с `set -euo pipefail`. Пути: `SPARK_SUBMIT=${SPARK_HOME:-/opt/spark}/bin/spark-submit --master local[*] --conf spark.driver.memory=2g`, `JOBS_DIR=${SCIPULSE_JOBS_DIR:-/opt/spark/jobs}`, `DQ_DIR=${SCIPULSE_DQ_DIR:-/opt/spark/dq}`, `HARVESTER_BIN=${HARVESTER_BIN:-/usr/local/bin/harvester}`. Скрипт делает `export PYTHONPATH=$JOBS_DIR:…`: `dq_run.py` импортирует `common`.
- **Последняя строка stdout всегда `rows_out=<int>`.** Значение — последняя строка `^rows_out=[0-9]+$` из вывода самой джобы, а если её нет, то `0`. Код выхода шага равен коду джобы. Неизвестный шаг или неверные аргументы дают код 2 и сообщение в stderr.
- Джобы coder-2 печатают `rows_out=N` там, где число уже посчитано: `bronze_to_silver` (строки батча), `gold_trends` и `gold_impact` (записанные строки), `reconcile` (пары), `dq_run` (число проверок), `maintenance` (переписанные файлы).
- `harvest`: передаёт аргументы дальше. При `HARVESTER_MODE=--offline` добавляет `--offline`.
- `link_entities`: если `$JOBS_DIR/link_entities.py` нет, печатает `skip: link_entities.py not present (S4-5)` и `rows_out=0`, код 0.
- `dq_silver`: использует `--suites ${DQ_SILVER_SUITES:-silver_papers} --fail-on error` **[А]**, пока P5 и P6 не добавят `silver_links` и `silver_code`.
- `backfill_openalex`: пока P7 не готов, код 1 и сообщение `not implemented (P7, S4-6)`. Заглушка допустима: DAG ручной, а зелёный no-op вводил бы в заблуждение.
- `replay_dlq`: `harvester replay-dlq --reason "$REASON" --since "$SINCE" [--dry-run]`. **C2 ещё не сделан**: сейчас harvester отвечает `unknown subcommand` (ВОПРОС 3).

**DAG `scipulse_etl`** (§8.2): `schedule="0 3 * * *"`, `start_date=2026-12-01 UTC`, `catchup=False`, `max_active_runs=1`, `dagrun_timeout=3h`; по умолчанию `retries=2`, `retry_delay=5m`, `retry_exponential_backoff=True`.

| task_id | таймаут | ретраи | пул | аргументы steps.sh |
|---|---|---|---|---|
| check_sources | 5m | 2 | — | PythonOperator, см. ниже |
| harvest | 45m | 2 | — | `--until {{ data_interval_end }} --sources {{ ti.xcom_pull(task_ids='check_sources') \| join(',') }}` |
| bronze_ingest | 30m | 2 | spark | `--trigger availableNow` |
| bronze_to_silver | 30m | 2 | spark | — |
| enrich_projects | 15m | 2 | spark | — |
| link_entities | 20m | 2 | spark | — |
| dq_silver | 20m | **0** | spark | `--run-id {{ ti.task_id }}-{{ ts_nodash }}-{{ ti.try_number }} --dag-run-id {{ run_id }}` |
| gold_trends | 20m | 2 | spark | — |
| gold_impact | 20m | 2 | spark | — |
| dq_gold | 10m | 1 | spark | как у dq_silver |
| reconcile | 15m | 1 | spark | `--window "{{ data_interval_start }}..{{ data_interval_end }}"` |

Рёбра **[А]**, восстановлены по правилам 1–4 §8.2: схема в markdown-копии ТЗ не сохранилась. `check_sources >> harvest >> bronze_ingest >> bronze_to_silver >> enrich_projects >> link_entities >> dq_silver >> [gold_trends, gold_impact] >> dq_gold`; `bronze_ingest >> reconcile`.
- Остальные DAG. `iceberg_maintenance`: `0 4 * * 0`, `rewrite_data_files >> expire_snapshots >> remove_orphan_files`, все задачи в пуле `spark`, `retries=1`, таймаут 60m **[А]**. `backfill_openalex`: без расписания, params `snapshot_path`, `filter`; `backfill_openalex >> dq_silver >> gold_trends`, у последней `--months all`. `dlq_replay`: без расписания, задача `replay_dlq`, params `reason` (`^[a-z0-9_]{1,64}$`), `since` (date-time), `dry_run` (bool, по умолчанию true). Params передаются в bash **только через `env=`** с `append_env=True`, не подстановкой в командную строку.
- `maintenance.py --action rewrite|expire|orphans [--tables …]`. По умолчанию обрабатываются все таблицы `lake.bronze` и `lake.silver` **[А]**. rewrite: `target-file-size-bytes=134217728`. expire: `older_than=now-7d`, `retain_last=20`. orphans: `older_than=now-3d`. Параметры взяты из §8.5; §6.6 с ним расходится (ВОПРОС 4). Теги не трогаются.
- **`dags/scipulse_lib/`** (в `.airflowignore`):
  - `callbacks.py`: `parse_rows_out(xcom) -> int` (строка `rows_out=N` → N, list → len, всё остальное → 0); `build_run_row(context, status, now) -> dict` с ключами ровно `run_id, dag_id, task_id, started_at, finished_at, duration_s, status, rows_out`; `run_id` берётся из `dag_run.run_id`, время в UTC в формате `YYYY-MM-DD HH:MM:SS`. Ещё `insert_rows(rows) -> None`: HTTP `INSERT INTO scipulse.ops_pipeline_runs FORMAT JSONEachRow` под `spark_writer`, таймаут 10 с. Ошибку она логирует и не пробрасывает. Колбэки: `on_success_callback` → `success`, `on_failure_callback` → `failed`.
  - `check_sources.py`: `check_sources(candidates, probe, kafka_ok, sr_ok) -> list[str]`. Кидает `RuntimeError`, если недоступны Kafka, SR или все источники сразу. По каждому недоступному источнику пишется строка с `task_id='check_sources:<src>'`, `status='skipped'` и `rows_out=0` **[А]**. Кандидаты берутся из `SCIPULSE_SOURCES=openalex,arxiv,inspire`. Если `HARVESTER_MODE=--offline`, API не опрашиваются.

**ClickHouse** (03_views.sql, гранты `grafana_ro` в 00_users.sql), `dm_pipeline_health` не меняется:
- `v_etl_last_run`: строки `ops_pipeline_runs` последнего `run_id` по `started_at` для каждого `dag_id`.
- `v_dq_last_run`: строки `ops_dq_results` последнего `run_id` по `ts` для каждого `suite`.
- `v_recon_24h`: `ops_reconciliation FINAL` с `checked_at > now() - INTERVAL 1 DAY`.

**Метрики.** Prometheus: `job_name: connect`, target `connect:9404`. Правило экспортёра даёт gauge `debezium_streaming_connected{server="cdc.registry"}` (MBean `debezium.postgres:type=connector-metrics,context=streaming,server=cdc.registry`, атрибут `Connected`). Коннектор называется `registry-postgres`, а `server` равен `topic.prefix`.

**Алерты** (`rules.yml`: папка `SciPulse`, группа `scipulse`, интервал 1m). Title — имя из таблицы, uid — `scipulse-<kebab>`. CH-запросы возвращают одну строку с колонкой `value`, порог `> 0`.

| title | запрос | for | noData |
|---|---|---|---|
| HarvesterDown | `up{job="harvester"}` < 1 | 5m | Alerting |
| SourceStale | `time() - harvester_last_success_timestamp_seconds` > 7200 | 10m | OK |
| NoNewPapers | `sum(increase(kafka_topic_partition_current_offset{topic=~"raw\\.papers\\..*"}[6h]))` == 0 | 0 | OK |
| ConsumerLagHigh | `sum by (consumergroup)(kafka_consumergroup_lag{consumergroup=~"ch_.*"})` > 10000 | 10m | OK |
| DlqRateHigh | `sum by (source)(increase(harvester_dlq_total[15m])) / clamp_min(sum by (source)(increase(harvester_fetched_total[15m])),1)` > 0.05 | 15m | OK |
| CdcDisconnected | `max(debezium_streaming_connected{server="cdc.registry"})` < 1 | 5m | Alerting |
| MartStale | `SELECT count() AS value FROM v_mart_freshness WHERE (mart!='dm_live_activity' AND fresh_at < now()-INTERVAL 26 HOUR) OR (mart='dm_live_activity' AND fresh_at < now()-INTERVAL 15 MINUTE)` | 0 | OK |
| DqFailed | `SELECT count() AS value FROM v_dq_last_run WHERE success=0 AND severity='error'` (проверки `warn` алерт не поднимают; решение владельца 2026-12-15) | 0 | OK |
| ReconMismatch | `SELECT count() AS value FROM v_recon_24h WHERE status!='ok'` | 0 | OK |
| EtlRunFailed | `SELECT count() AS value FROM v_etl_last_run WHERE status='failed'` | 0 | OK |

**Дашборды.** Файлы `platform/grafana/dashboards/{research-trends,hep-software-impact,live-activity,pipeline-health}.json`, uid `scipulse-<имя файла>`. Datasource указывается только uid: `prometheus` или `clickhouse`. CH-панели читают только объекты с грантом `grafana_ro`. В Pipeline health есть панели: up harvester, lag `ch_*`, доля DLQ, `dm_pipeline_health`, `v_mart_freshness`, `v_etl_last_run`, `v_dq_last_run`, `v_recon_24h`, CDC connected. Контакт-пойнты не провижинятся, лежит только `alerting/contact-points.telegram.yml.example` **[А]**.

## 3. Порядок

- coder-1: C3 (и JMX, если его отдадут coder-1). Работает параллельно с coder-2, общих файлов нет.
- coder-2 строго по очереди: **M3 → M6 → P2 → P4**. M3 и M6 короткие и трогают `dq_run.py` и `reconcile.py`, в которые P2 потом добавляет `rows_out`. P2 идёт раньше P4: он на критическом пути (S3-2 → S3-3 → S3-5), а сборку образа Airflow владелец делает дольше всего. Пока владелец собирает `scipulse/airflow` и прогоняет DAG, coder-2 делает P4. Контракты P4 (`ops_pipeline_runs`, представления) зафиксированы выше, поэтому P4 не ждёт живых данных P2.
- Тестер начинает сразу после утверждения спеки и пишет тесты по контрактам, а не по коду. Прогон — когда сдан соответствующий кусок.

## 4. Сценарии для тестера

- **INSPIRE, фикстуры** в `data/cache/inspire/`: `01_valid_literature.json` (3 hit: с DOI; без DOI, но с arXiv; с GitHub в `public_notes`), `02_invalid_literature.json` (без `titles`, плохой DOI, без `authors`, `earliest_date` в будущем, без `earliest_date`), `03_corrupt.json` (обрезанный JSON). Ожидается 3 валидных записи и 6 в DLQ с причинами `missing_title, bad_doi, no_authors, future_published_at, missing_published_at, parse_error`. Итог e2e «3+2+11» пересчитать.
- **Маппер INSPIRE:** ключ `doi` или `inspire:<cn>`; DOI нормализуется (`https://doi.org/` и регистр); `earliest_date` вида `2024`, `2024-05`, `2024-05-07`; ORCID только из `schema=ORCID`; `journal_ref` null без журнала; GitHub-ссылка получает kind `code`.
- **Источник (httptest):** между запросами ≥ 1 с, при `INSPIRE_POLITE_DELAY=0` тоже 1 с; 429 с `Retry-After` повторяется, после 5 неудач — `Err`; 500 даёт `Err`, курсор не двигается; `total > 10000` даёт `Err`; переход по `links.next` и остановка без него; в `q` попадает `du >=` из курсора.
- **steps.sh** (bash, `spark-submit` и `harvester` подменены заглушками в `PATH`): последняя строка равна `rows_out=<int>`; без строки от джобы `rows_out=0`; код выхода джобы сохраняется; неизвестный шаг даёт 2; `link_entities` без файла даёт 0; в офлайн-режиме у `harvest` есть `--offline`.
- **callbacks и check_sources:** `parse_rows_out` для `"rows_out=7"`, `None`, `["a","b"]`, мусора; `build_run_row` даёт ровно 8 ключей, время в UTC; ошибка HTTP не всплывает; `check_sources` при одном недоступном API, при всех недоступных, при упавшей Kafka.
- **Импорт DAG** (venv `apache-airflow==3.0.6` с constraints; если поставить нельзя, `importorskip` и команда для стенда): 4 DAG, у `scipulse_etl` ровно 11 задач с именами из таблицы, нет циклов, рёбра как в разделе 2; все задачи, кроме `check_sources` и `harvest`, в пуле `spark`; таймауты и ретраи как в таблице (`dq_silver` с `retries=0`); `catchup=False`, `max_active_runs=1`. Цели `up-full` и `demo-slice` в Makefile; сервисы Airflow с профилями `full, ml` и без `docker.sock`.
- **Дашборды и алерты:** валидный JSON и YAML; 4 уникальных uid; datasource uid только из `{prometheus, clickhouse}`; объекты из FROM в CH-запросах есть в грантах `grafana_ro`; в `rules.yml` ровно 10 title из §9.2 с `for` по таблице; `condition` ссылается на существующий refId. CH-запросы алертов и представлений выполняются на локальном ClickHouse с засеянными `ops_*` (провал в последнем прогоне → 1, в предыдущем → 0). В `prometheus.yml` есть job `connect`, а в compose нет `GF_INSTALL_PLUGINS`.
- **M3:** `rows > prev` подтверждается; `rows < prev` отклоняется с `accept_refused`; `prev=none` и `rows == prev` не меняются; другие проверки не затрагиваются.
- **M6:** подменить `_max_kafka_ts` (`None` / час не закрыт), убедиться, что `check_repair_allowed` вызван до `_max_kafka_ts_by_topic` и `ch_http_exec`, `RepairRefused` поднят, `main` возвращает 1.

## 5. Риски и вопросы

Риски:
- Сборки идут только у владельца. Возможная ошибка — путь `py4j-*.zip` в Spark-образе: проверить `docker run --rm scipulse/spark:3.5.3 ls /opt/spark/python/lib`.
- Если `spark` не собран до `airflow`, `COPY --from` упадёт. Поэтому `make up-full` собирает `spark` первым, для PowerShell нужны две команды.
- `PYTHONPATH` для `dq_run.py` под `spark-submit` проверяется только живьём.
- На офлайн-стенде `NoNewPapers`, `MartStale` и `SourceStale` будут гореть: данных нет по-настоящему.
- Контекст сборки — корень репозитория, без `Dockerfile.dockerignore` в него уйдёт `data/`.
- Память `full` около 13,3 ГБ.

ВОПРОСЫ к владельцу:
1. На какую глубину INSPIRE собирает при первом запуске без курсора (предлагаю 7 дней)? Подходит ли общий запрос `primarch hep-ex`?
2. Кто делает JMX-агент Debezium (`platform/debezium`, зона coder-1 по плану C7): coder-1 (рекомендую) или coder-2 с разрешением на эти файлы?
3. `harvester replay-dlq` (C2) не реализован, поэтому DAG `dlq_replay` будет падать. Включать C2 в этот раунд для coder-1?
4. Обслуживание Iceberg: §8.5 (expire 7 дней и ≥ 20 снапшотов, orphans 3 дня, раз в неделю) или §6.6 (expire 14 дней, orphans раз в месяц)? Сейчас взят §8.5.
5. Рёбра графа `scipulse_etl` восстановлены по тексту §8.2, картинки в md нет. Подтвердите, что цепочка такая: `enrich_projects → link_entities → dq_silver`, а `gold_impact` идёт параллельно `gold_trends`.
6. Вход в Airflow UI: пароль из `AIRFLOW_ADMIN_*` через SimpleAuthManager (предлагаю) или без входа (порт только на 127.0.0.1)?
7. Telegram в S3: достаточно примера контакт-пойнта, или его провижинить сразу (тогда нужны непустые `GF_TELEGRAM_*`)?
