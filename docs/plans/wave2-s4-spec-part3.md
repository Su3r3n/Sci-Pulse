# S4, срез 3 (P7: S4-6): бэкфилл OpenAlex из CC0-снапшота

Архитектор, 2026-12-11. База: `claude/upbeat-goodall-bw07ld` @ `06abc87`. Источники: `wave2-plan.md` (разд. 1 P7; риски «OpenAlex»; решения владельца п. 4; сценарий стенда «двойной backfill»), `docs/sources.md`, `harvester-go/internal/source/openalex.go`, `pipeline/{mapper,validator}.go`, `platform/spark/{bronze_to_silver,paper_merge,common}.py`, `platform/dq/dq_run.py`, ADR-006.
Срез делается **без Docker и сети**: `pytest tests platform/spark` (чистые функции без pyspark; Spark+Iceberg тесты пропускаются без jar). Живого снапшота нет, только синтетические фикстуры. **[А]** означает решение архитектора: в ТЗ его нет. Кодер его сам не меняет.

## 1. Вход: формат снапшота и параметры

- Формат как в CC0-снапшоте `s3://openalex/data/works/updated_date=YYYY-MM-DD/part_NNN.gz` (с 2026 года путь `data/jsonl/works/updated_date=…/part_NNNN.gz`, формат тот же; H4): gzip JSON Lines, одна строка = один объект Work. Джоба читает рекурсивно `**/*.gz` и `**/*.jsonl` (несжатый, для фикстур) **[А]**; прочие файлы (`manifest`) игнорирует.
- Нужные поля Work (как в `mapper.go: openAlexWork`): `id, doi, ids.doi, ids.arxiv, title, abstract_inverted_index, publication_date, updated_date, cited_by_count, authorships[].author.{display_name,orcid}, authorships[].institutions[].display_name, authorships[].raw_affiliation_strings, topics[].{id,display_name}, primary_topic.id, concepts[].{id,display_name}, primary_location.{landing_page_url,pdf_url}, locations[], open_access.oa_url`.
- Корень: `BACKFILL_ROOT` (по умолчанию `/opt/airflow/data/backfill`; на хосте `data/backfill/`, в `.gitignore`). `--snapshot-path` относителен корню или абсолютен, но после `resolve()` обязан лежать внутри корня, иначе exit 2 **[А]**.
- `--filter`: тот же синтаксис, что у harvester (`openalex.go:419`, `topics.id:T…|T…`): клаузы через `,` (И), значения через `|` (ИЛИ). Поля: `topics.id` (любой из `topics[].id`), `primary_topic.id`, `concepts.id` (любой из `concepts[].id`). Id сравниваются после среза `https://openalex.org/` и `upper()`. Пустой фильтр или неизвестное поле: exit 2 **[А]**. Конкретные id для «hep-ex» в коде **не зашиваются**: в OpenAlex нет категорий arXiv (вопрос В1).
- `--month YYYY-MM` (необязателен): оставить работы с `publication_date[:7] == month` **[А]** (вопрос В2). Пусто: без фильтра по месяцу.

## 2. Путь в silver и правило слияния

**Вариант: прямо в `lake.silver.papers`, минуя Kafka и bronze** **[А]**. Обоснование: снапшот уже локальный и CC0; через Kafka пришлось бы гнать гигабайты через harvester/Avro/bronze, watermark `bronze_to_silver` смешал бы бэкфилл с потоком, а правило «API побеждает при равном `updated_at`» в общем MERGE (`>=`) не выражается. Цена: маппинг Work → paper.v1 дублируется на Python (зеркало `mapOpenAlex` + `ValidatePaper` 1:1; arXiv id только из `ids.arxiv`, как в Go, чтобы `paper_key` совпадал с API-записью).

Конвейер `backfill_openalex.py`: файлы → строки → `parse_line` → `matches_filter`/`in_month` → `to_paper_row` → DataFrame (15 колонок paper.v1: `source, source_id, doi, arxiv_id, title, abstract, comments, journal_ref, authors, topics, published_at, updated_at, cited_by_count, links, ingested_at`) → `prepare_paper_updates` → left join с текущим silver по `paper_key` → `merge_backfill` построчно → только изменённые строки → `MERGE INTO lake.silver.papers t USING s ON t.paper_key = s.paper_key WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *`.
- `prepare_paper_updates(spark, paper_df) -> DataFrame` выносится из `bronze_to_silver.merge_papers` (нормализация DOI/arXiv, `topics_map.csv`, `resolve_paper_keys` + `attach_silver_keys`, `dedup_batch`, пустые `project_slugs/repo_links`) без изменения поведения; `merge_papers` = `prepare_paper_updates` + прежний SQL MERGE **[А]**.
- `paper_merge.dedup_batch`: в окна `w_src`, `w_latest`, `w_authors` добавить последним ключом `source_id asc` (детерминизм при равных `updated_at/ingested_at`, иначе дубль DOI у двух work даёт разный результат прогонов) **[А]**.
- `ingested_at` = время старта прогона (одно на прогон, UTC) **[А]**: DQ проверяет строки по `ingested_at` (`dq_run.py`), а неизменённые строки не пишутся, поэтому повтор ничего не меняет.

**«Запись из API»** = любая строка, уже лежащая в silver (её принёс harvester). `merge_backfill(t, s)`, `newer = s.updated_at > t.updated_at` (строго; при равном или более раннем побеждает silver):
| поле | t нет | newer | не newer |
|---|---|---|---|
| все | `s` (INSERT) | | |
| `title, links` | | `s` (`links` если непуст) | `t` |
| `abstract` / `authors` | | `coalesce(s,t)` / `s` если непуст | `t` |
| `doi, arxiv_id` | | `coalesce(t, s)` | `coalesce(t, s)` |
| `sources`, `topics` | | `distinct(t ++ s)` | то же |
| `source_ids` | | `t` ⊕ `s` (ключи `s` вытесняют) | `s` ⊕ `t` (ключи `t` сохраняются) |
| `topic_l1/l2` | | как в `merge_papers` (`Other`/`General` заполняются) | то же |
| `cited_by_count` (R4) | | `greatest(coalesce(t,0), coalesce(s,0))` как в `merge_papers` | то же |
| `updated_at` | | `max` | `max` |
| `published_at, comments, journal_ref, project_slugs, repo_links` | | `t` | `t` |
| `ingested_at` | | `s` | `s` (если строка изменилась) |
Возврат `None`, если результат равен `t` по всем полям, кроме `ingested_at` (строка не пишется).

## 3. Идемпотентность

Повторный прогон с теми же аргументами даёт `rows_out=0` и не создаёт снапшот Iceberg (пустой набор → MERGE не вызывается). Контрольная сумма silver (`checksum_sql()`):
`SELECT count(*), bit_xor(xxhash64(paper_key, doi, arxiv_id, sources, array_sort(map_entries(source_ids)), title, abstract, comments, journal_ref, authors, topics, topic_l1, topic_l2, published_at, updated_at, cited_by_count, links, ingested_at, project_slugs, repo_links)) FROM lake.silver.papers` (map не хешируется напрямую). На стенде дополнительно `groupBitXor(cityHash64(...))` по `dm_research_trends` (ТЗ §8.2), до и после второго DAG-рана.

## 4. Контракт `platform/spark/backfill_openalex.py`

Модуль импортируется **без pyspark** (импорт pyspark только внутри Spark-функций и `main`). Чистые функции:
- `parse_filter(expr: str) -> dict[str, frozenset[str]]` (ValueError на ошибку); `matches_filter(work: dict, flt) -> bool`; `in_month(work: dict, month: str | None) -> bool`.
- `parse_line(line: str | bytes) -> dict | None` (None: не JSON или не объект).
- `reconstruct_abstract(idx: dict[str, list[int]]) -> str` (сортировка по `(pos, word)` **[А]**).
- `to_paper_row(work: dict, ingested_at: datetime) -> dict | None`: зеркало `mapOpenAlex`, None при нарушении `ValidatePaper` (нет `id`/title/`publication_date`, дата > now+24h, DOI не `^10\.\d{4,9}/\S+$`, нет авторов). Даты: ISO с/без зоны и `YYYY-MM-DD`, наивные = UTC; нет `updated_date` → `published_at`.
- `merge_backfill(t: dict | None, s: dict) -> dict | None` по таблице разд. 2; `list_snapshot_files(root: Path, snapshot_path: str) -> list[Path]` (ValueError вне корня); `checksum_sql(table="lake.silver.papers") -> str`.
- Spark: `read_snapshot(spark, files, flt, month, ingested_at) -> (DataFrame, stats: dict)`, `backfill(spark, paper_df) -> int`.

CLI: `backfill_openalex.py --snapshot-path P --filter F [--month YYYY-MM] [--checksum-only]`. Печать: `backfill: files=N lines=N bad=N filtered_out=N invalid=N candidates=N written=N`, последней строкой `rows_out=<written>` (`--checksum-only`: `checksum=<count>:<xor>`, `rows_out=0`).
Коды выхода: 0 успех (в т. ч. пустой месяц, 0 кандидатов); 2 неверные аргументы (фильтр, месяц, путь вне корня, нет ни одного файла); 1 ошибка выполнения или `bad/lines > BACKFILL_MAX_BAD_RATIO` (по умолчанию 0.01) **до любого MERGE** **[А]**.

## 5. DAG и steps.sh

- `steps.sh`: `step_backfill_openalex() { spark_job "$JOBS_DIR/backfill_openalex.py" --snapshot-path "${SNAPSHOT_PATH:-}" --filter "${FILTER:-}" ${MONTH:+--month "$MONTH"} "$@"; }`. `step_dq_silver`: при непустом `DQ_APPROVED_BY` добавляет `--accept-row-count --approved-by "$DQ_APPROVED_BY"`, иначе без изменений.
- DAG `backfill_openalex`: params `snapshot_path` (pattern `^[A-Za-z0-9_./=-]+$`), `filter` (`^[A-Za-z_.]+:[A-Za-z0-9|]+(,[A-Za-z_.]+:[A-Za-z0-9|]+)*$`), `month` (`^(\d{4}-\d{2})?$`, default `""`), `approved_by` (`^[A-Za-z0-9_.@-]{0,64}$`, default `""`) **[А]**. Всё только через `env` (`SNAPSHOT_PATH, FILTER, MONTH`; у `dq_silver` — `DQ_APPROVED_BY`), `append_env=True`; в `bash_command` нет `params`. Граф и `gold_trends --months all` не меняются.
- `docker-compose.yml`: том `./data/backfill:/opt/airflow/data/backfill:ro` у Airflow-сервисов, где смонтирован `./data/cache`; `.gitignore`: `data/backfill/*`, `!data/backfill/.gitkeep` **[А]**.

## 6. Карточки и порядок

| Карточка | Кто | Файлы | Готово, когда |
|---|---|---|---|
| K1 джоба | coder-2 | `platform/spark/{backfill_openalex,bronze_to_silver,paper_merge}.py` | разд. 2–4; существующие `platform/spark/test_*` зелёные |
| K2 обвязка | coder-2 | `platform/etl/steps.sh`, `platform/airflow/dags/backfill_openalex.py`, `docker-compose.yml`, `.gitignore`, `data/backfill/.gitkeep` | разд. 5; `bash -n steps.sh` |
| T тесты | tester | `tests/spark/test_backfill_openalex.py`, `tests/fixtures/backfill/**`, `tests/test_steps_sh.py`, `tests/test_dags.py`, `docs/runbook.md` | сценарии ниже; раздел runbook «Бэкфилл OpenAlex» (скачивание, запуск, сверка сумм) |

Порядок: K1 ‖ K2 ‖ T (по контракту), затем прогон тестов. Тесты пишутся по этой спеке, не по коду.

**Сценарии тестера.** Фикстура: `updated_date=2026-11-02/part_000.jsonl` (+ gz-копия, создаётся в `tmp_path`), 8–10 work.
1. Основной: 3 подходящих work → 3 строки, поля как у `mapOpenAlex` (DOI без префикса, abstract из inverted index, ORCID без `https://orcid.org/`, `source="openalex"`, `source_id` без префикса).
2. Фильтр: work без нужного `topics.id`/`primary_topic.id` отброшен; `parse_filter("")`, `parse_filter("foo.id:X")` → ValueError; CLI → exit 2.
3. Пустой месяц: `--month` без работ → exit 0, `rows_out=0`.
4. Дубль `work_id` (разные `updated_date`) → берётся поздний; два work с одним DOI и равным `updated_at` → результат одинаков при перестановке строк.
5. Битая строка: 1 из 200 → пропущена, exit 0; 5 из 10 → exit 1, MERGE не было. Невалидный work (нет авторов/title, плохой DOI) → `invalid`, не `bad`.
6. `merge_backfill`: t.updated_at > s → title/authors/links из t, `cited_by_count` = max, `sources` содержит `openalex`; равные `updated_at` → контент t; s новее → контент s, `published_at` из t; t нет → INSERT.
7. Идемпотентность: `merge_backfill(merge_backfill(t, s) or t, s) is None`; с Iceberg — `checksum_sql` до/после второго `backfill` равны, второй `rows_out=0`.
8. Путь вне `BACKFILL_ROOT` (`../`, абсолютный чужой) → exit 2; нет файлов → exit 2.
9. `steps.sh`: аргументы из env доходят до stub spark-submit, `rows_out` прокидывается; `DQ_APPROVED_BY` даёт оба флага, без него флагов нет (старый `test_backfill_openalex_not_implemented` заменить). `test_dags`: новые params, env, нет `params` в командах.

## 7. Риски и допущения
- Маппинг дублирует Go-маппер: расхождение даст разный `paper_key`. Тест 1 сверяет с теми же ожиданиями, что `mapper_test.go`.
- `xxhash64` по массивам структур и `UPDATE SET *` требуют Iceberg-jar: в песочнице без jar эти тесты skip; полная проверка на стенде.
- `row_count_change` (`thresholds.yaml`, 50%) уронит `dq_silver` на первом бэкфилле без `approved_by`.
- Гонка с `bronze_to_silver` закрыта пулом `spark` (1 слот); MERGE готовыми строками поверх параллельной записи иначе потерял бы её.
- Объём: 1–2 ГБ gzip читаются Spark-ом (gz не делится, параллелизм = число файлов); `merge_backfill` идёт через RDD на Python.

## 8. Вопросы владельцу
- **В1.** Какие id OpenAlex считать «hep-ex» (`topics.id`/`primary_topic.id`/`concepts.id`, список)? Категорий arXiv в OpenAlex нет.
- **В2.** «Один месяц» — это месяц `publication_date` или партиции снапшота `updated_date=` за месяц? Какой именно месяц?
- **В3.** Как срез попадает в `data/backfill/`: владелец скачивает сам (`aws s3 cp --no-sign-request`, команда в runbook), или нужен скрипт скачивания с фильтром в P7? Партиции `updated_date` за месяц без фильтра могут быть заметно больше 1–2 ГБ.
- **В4.** Подходит ли параметр `approved_by` для прохождения `row_count_change` после бэкфилла, или DQ для этого DAG нужно настроить иначе?

**Ответы владельца (H4, 2026-12-15):** В1 — `topics.id:T10048`. В2 — месяц `publication_date` 2026-11, но в снапшоте 2026-10-14 работ
ноября нет, а месяц партиций весит 185-325 ГБ; поэтому срез — два файла последней партиции `updated_date=2026-10-14` (1,3 ГБ) без
фильтра месяца. В3 — скачивание вручную по runbook («Бэкфилл OpenAlex»). В4 — да, `approved_by` в первом прогоне.
