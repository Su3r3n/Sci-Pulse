# Волна 1 — финальная приёмка (критик/ревьюер + тестер)

- **Дата:** 2026-12-02. **Ревизия:** `HEAD` = `b951bfb`, ревью диффа `781445f..HEAD` (20 коммитов, 28 файлов).
- **Живая часть** подтверждена владельцем на Windows + Docker Desktop: стек core healthy, сид, Debezium RUNNING, CDC → ClickHouse,
  harvester `--offline` (3 OpenAlex / 2 arXiv / 11 DLQ), Spark `bronze_ingest → bronze_to_silver → enrich_projects → silver_to_gold_{trends,impact}`,
  `v_hep_software_impact` = 4 строки, Grafana читает. В песочнице стенд **не** поднимался: ниже только статические проверки и тесты.

## Вердикт

**Принять с замечаниями.** Блокеров нет. Два «важных» замечания (И1, И2) касаются повторных и живых прогонов, а не демо-среза.
Их нужно закрыть до Волны 2: там harvester и Spark пойдут по расписанию.

## Запуски (в песочнице)

| Команда | Результат |
|---|---|
| `python3 -m pytest tests -q` | `43 passed, 1 skipped` (skip: live registry, нужен `RUN_LIVE_REGISTRY_TESTS=1`) |
| `cd platform/spark && python3 -m pytest -q` | `16 passed, 3 skipped`. Пропущены `test_ch_insert`, `test_paper_merge`, `test_silver_merge`: **pyspark не установлен** (не ставил) |
| `GOWORK=off go vet ./... && go test -count=1 -race ./...` в common-go, registry-go, harvester-go, loadgen-go, tests | vet чисто, всё `ok` |
| `gofmt -l services tests` | пусто |
| `git ls-files` | `.env`, `secrets/`, `*.exe`, `*.jar`, файлы > 1 МБ не отслеживаются. В `data/cache` в git только 6 фикстур `0*_*` (`.gitignore`: `data/cache/*`) |
| Порты в `docker-compose.yml` | все 15 привязок на `127.0.0.1` |

## Пункты Волны 1 → статус

| Пункт | Статус | Доказательство |
|---|---|---|
| c1-1 Avro-контракты, `init_registry.sh` + BACKWARD | готово | `contracts/*.avsc` (7 шт.), `tests/test_contracts_compat.py`; CR-фикс `scripts/init_registry.sh:48` |
| c1-2 `common-go` | готово | go test ok |
| c1-3 `registry-go` + `registry.json` | готово | go test ok; плоский конфиг `platform/debezium/registry.json` (L1), RUNNING у владельца |
| c1-4 harvester (`run`/`--once`/`--offline`, DLQ) | готово, с И2 | `cmd/harvester/main.go:64-83`; курсор по `publication_date` (ADR-006) `internal/source/openalex.go:318,403,407` |
| c2-1 compose (127.0.0.1, mem_limit, healthcheck), Makefile | готово | L2/L5 `docker-compose.yml:90,126,198`; MinIO `bitnamilegacy` `:259,270`; Makefile `up…seed, demo-slice` |
| c2-2 pg-init, kafka-init, minio-init | готово | живой подъём у владельца; `.gitattributes` убирает падение на CRLF |
| c2-3 DDL ClickHouse, очереди, MV/View, пользователи | готово | `02_queues.sql` (L3, 500 мс); `00_users.sql:7,9` readonly=2 |
| c2-4 Spark-джобы v0 + REPLACE PARTITION | готово, с И1, m8, m9 | `paper_merge.py`, `project_match.py` (ADR-007), `silver_to_gold_impact.py:52-69` (HTTP JSONEachRow) |
| t-1 ADR-001…005, 110 | готово (+006, 007) | `docs/adr/` |
| t-2 офлайн-фикстуры | готово | `data/cache/{arxiv,openalex}/0[1-3]_*` |
| t-3 тесты схем, интеграция registry, e2e CDC | готово | `tests/`, `scripts/measure_cdc_latency.py` (p95 1.525 с в `wave1-final-check.md`) |
| t-4 ревью имён топиков, колонок, групп | готово | `tests/test_wave1_topology.py` |

## Замечания

| # | Серьёзность | Файл:строка | Суть и предложение | Владелец |
|---|---|---|---|---|
| И1 | **важно** | `platform/spark/paper_merge.py:48` | `map_from_entries(collect_list(struct(source, source_id)))` падает с `DUPLICATED_MAP_KEY` (политика Spark по умолчанию `EXCEPTION`), если в батче **две записи одного источника** с одним `paper_key`. Как это случается: в офлайн-демоне фикстуры переигрываются на каждом рестарте и раз в `HARVESTER_POLL_INTERVAL`; arXiv v1/v2 сводятся к одному ключу после `v\d+$`; `from_publication_date` включительный; `reset_watermark.py` перечитывает весь bronze. Это противоречит ADR-006:16 («дубли снимает MERGE»). Тесты этот случай не покрывают (`test_paper_merge.py` берёт разные источники). **Предложение:** перед агрегацией сводить к одной записи на `(paper_key, source)` (row_number по `updated_at desc, ingested_at desc`) и добавить тест «два OpenAlex-рекорда одного W-id в батче» | coder-2 |
| И2 | **важно** (живой режим) | `services/harvester-go/internal/source/openalex.go:318,407` | Курсор равен `publication_date` последней записи при `sort asc`, верхней границы нет. В OpenAlex встречаются будущие даты публикации (номер журнала на следующий год, ошибки в данных). Курсор «улетает» вперёд, и все следующие проходы с `from_publication_date:<будущее>` пропускают свежие работы. **Предложение:** добавить `to_publication_date:<сегодня UTC>` или ограничивать курсор `min(cursor, today)` и покрыть это тестом в `openalex_test.go`. Отметить в ADR-006 | coder-1 |
| m9 | важно (открыт) | `platform/spark/bronze_to_silver.py:211-213` | `MERGE … ON key OR doi OR arxiv_id`: одна строка-источник может совпасть с двумя целевыми строками (одна заведена по DOI, другая по arXiv id). Тогда Iceberg падает на проверке cardinality. Внутри батча слияние идёт только по `paper_key`, поэтому OpenAlex (ключ = DOI) и arXiv без DOI (ключ = arXiv id) дают две строки silver. **Предложение:** перед MERGE разрешать ключ через lookup существующих `doi/arxiv_id` и делать MERGE только по `paper_key`. Срок S3 | coder-2 |
| m8 | мелочь (открыт) | `bronze_to_silver.py:72-76,118` | `from_avro` читает фиксированной схемой `paper.v1`. Если writer-схема в SR эволюционирует, байты v2 под reader v1 не прочтутся. **Предложение:** группировать по schema id из wire-header и брать writer-схему из SR. Срок Волна 2 | coder-2 |
| L6 | мелочь (открыт) | `docker-compose.yml:498`, `README.md` (раздел «Особенности») | `GF_INSTALL_PLUGINS` без сети уводит Grafana в рестарт-цикл. **Предложение:** собственный образ или том с вшитым `grafana-clickhouse-datasource` нужной версии | coder-2 |
| R4 | закрыт (ADR-006) | `docs/adr/ADR-006-*` | Правки уже вышедших статей на бесплатном плане не подтягиваются, и это осознанное решение. Обновление `cited_by_count` перенести в задачи Волны 2 | coder-1 |
| m-a | мелочь | `platform/clickhouse/00_users.sql:7,9` | `readonly=2` нужен плагину, но позволяет `grafana_ro` снять лимиты (`max_execution_time=0`, `max_memory_usage`). Запись по-прежнему запрещена: только SELECT. **Предложение:** профиль с `CONSTRAINTS max_execution_time MAX 60, max_memory_usage MAX …` | coder-2 |
| m-b | мелочь | `README.md` (раздел «Особенности», живой кэш harvester) | Живой кэш пишется в тот же `data/cache`, и потом его читает `--offline`. Очистка описана только в README. **Предложение:** отдельный каталог для живого кэша (`data/cache/live/`) или для фикстур (`data/fixtures/`) | coder-1 |
| m-c | мелочь | `README.md` (`git rm -rf --cached . && git reset --hard`) | `git reset --hard` молча сотрёт незакоммиченные правки. **Предложение:** добавить предупреждение или заменить на `git add --renormalize .` | coder-2 |
| m-d | мелочь | `README.md` (MinIO), `docker-compose.yml:259` | `bitnamilegacy/minio` — архивный образ без обновлений безопасности, в README заглушка «нужен отдельный ADR». **Предложение:** ADR-008 до релиза | coder-2 |
| m-e | мелочь | `platform/spark/enrich_projects.py:100-124` | Пересчёт «заменой» (ADR-007) делает MERGE по **всем** строкам silver при каждом запуске и переписывает всю таблицу (copy-on-write). Для Волны 1 это допустимо. **Предложение:** обновлять только строки, где значения изменились (`WHEN MATCHED AND (t.repo_links <> s.repo_links OR t.project_slugs <> s.project_slugs)`) | coder-2 |
| m-f | мелочь | `platform/spark/reset_watermark.py:16` | `job` из argv подставляется в SQL через f-string. Утилита ручная, но лучше проверять имя по белому списку | coder-2 |
| m-g | мелочь | `docker-compose.yml:388` | `command: ["${HARVESTER_MODE:---offline}"]` — это один аргумент. Значение `HARVESTER_MODE="run --offline"` даст `unknown subcommand`. **Предложение:** уточнить в `.env.example`, что допустимы только `run`, `--offline`, `--once` | coder-1 |

Без замечаний: `.gitattributes` (LF для sh/sql/py/go/yml, `*.exe binary`), `init_registry.sh:48` (`sub(/\r$/,"")`), `ch_insert_json` (`common.py:186`, basic auth, ошибка → исключение, учётка `spark_writer` без новых прав), права `spark_writer` (`00_users.sql`, TRUNCATE только на `*_stage`), harvester `depends_on: minio-init`, правка `source_ids` в MERGE от DUPLICATED_MAP_KEY (`bronze_to_silver.py:218-222`), whole-word-сопоставление ключевых слов (`project_match.py:20`). Секретов в логах harvester нет: URL проходит через `redactURL`.

## Не проверено

- Spark-тесты с pyspark и Iceberg (`test_paper_merge`, `test_silver_merge`, `test_ch_insert`): pyspark в песочнице нет. Корректность `dedup_batch`/MERGE подтверждена только живым прогоном владельца на одном батче.
- Живой стек в песочнице: compose, CDC, Grafana. Всё это опирается на подтверждение владельца, логи не приложены.
- Онлайн-режим harvester (`HARVESTER_MODE=run`) против настоящего OpenAlex/arXiv, включая И2.
- Повторные прогоны `bronze_to_silver` после второй переигровки фикстур или `reset_watermark` (сценарий И1). Это вывод из кода и семантики Spark, на стенде не воспроизводилось.
- `make up` с `--build` без интернета (L6, сборка Dockerfile).


## Дополнение: исправлено после приёмки (2026-12-02)

| # | Замечание | Что сделано |
| --- | --- | --- |
| 1 | `paper_merge.py`: `DUPLICATED_MAP_KEY` при двух записях одного источника в батче | Воспроизведено локально. Перед агрегацией остаётся одна последняя запись на пару (статья, источник); тест `test_same_source_twice_in_one_batch_does_not_fail` |
| 2 | `openalex.go`: у курсора по `publication_date` нет верхней границы | В фильтр добавлен `to_publication_date:<сегодня UTC>` (в режиме `updated_date` не нужен); тесты с инжектируемыми часами |
| 3 | Записи OpenAlex и arXiv без DOI оставались двумя строками silver в одном батче | Воспроизведено локально. `resolve_paper_keys`: запись arXiv с тем же `arxiv_id` наследует DOI, получается один ключ; тесты, в том числе на отсутствие склейки через пустой `arxiv_id`. **Остаётся:** проверка кардинальности `MERGE ... OR` для уже существующих дублей в silver |

Открытыми остаются m8 (`from_avro` с writer-схемой), L6 (плагин Grafana без интернета), профиль `CONSTRAINTS` для `grafana_ro` и отдельный ADR на `bitnamilegacy/minio`.
