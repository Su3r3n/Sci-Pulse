# S4, срез 2 (P6: S4-5, S4-7): связывание статей с репозиториями и gold v1

Архитектор, 2026-12-11. База: ветка `claude/upbeat-goodall-bw07ld` @ `efebdce`. Источники: `wave2-plan.md` (разд. 1 P6, T1, T2; разд. 2 «Silver DDL», «Правила связывания», «DQ»; разд. 4, решение 3), ТЗ `SciPulse Platform -part1_document.md` (§6.3 DDL `paper_repo_links`, §6.4, §8.2, §8.3 `silver_links`), ADR-007, `wave2-s4-spec-part1.md`.
Срез делается **без Docker и сети**: `pytest platform/spark`, `pytest tests` (pyspark 3.5.3 + Iceberg jar; ClickHouse не нужен). **[А]** означает решение архитектора: в ТЗ его нет. Оспорить можно у оркестратора, кодер его сам не меняет.

## 1. `platform/spark/link_rules.py` (новый, чистые функции над DataFrame, без I/O)

Константы: `CONF = {"R1": 0.9, "R2": 0.95, "R3": 0.5}`, `THRESHOLD = 0.7`, `RULES = ("R1", "R2", "R3")`.
Выход каждой `rN_links`: ровно колонки `paper_key string, repo_full_name string, rule string, confidence double, evidence string`. Одна строка на `(paper_key, repo_full_name, rule)`: если совпадений несколько, берётся минимальная `evidence` (детерминизм) **[А]**. `repo_full_name` всегда `lower(trim())`. `evidence` обрезается до 300 символов **[А]**. Строки с пустым `paper_key` или `repo_full_name` отбрасываются.
Реализация встроенными функциями Spark предпочтительна. Если нужен Python UDF, переиспользовать `repo_names.py` / `project_match.keyword_in_text` и в `link_entities.main` добавить их через `addPyFile` (как `enrich_projects.py`).

**Входы** (собирает `link_entities.py`, тесты передают мини-DataFrame):
- `papers`: подмножество `silver.papers`: `paper_key, doi, arxiv_id, title, abstract, comments, journal_ref, links array<struct<url,kind>>, authors array<struct<name,orcid,affiliations array<string>>>`.
- `repos`: `[repo_full_name, project_slug]`, репозитории реестра (`v_repos_current` ⋈ `v_projects_current`, как `repo_slugs` в P5).
- `software`: `silver.software_records` (`record_doi, related_identifiers, repo_full_name`, …).
- `projects`: `[project_id long, project_slug, name, repo_full_name]`, одна строка на проект; `repo_full_name` — его репозиторий с `is_primary=1`, иначе `min(github_full_name)`; проект без репозиториев в DataFrame не попадает **[А]**.
- `insts`: `[project_id long, institution_name]` = `v_project_institutions_current` ⋈ `v_institutions_current` (`name`).

**`r1_links(papers, repos)`**, R1, 0.9. Ищется `github\.com/([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+)` (= `repo_names.GH_REPO_PATTERN`) в `comments`, `journal_ref`, `abstract` и каждом `links[].url`. Нормализация совпадения как `repo_names.normalize_repo`: срезаются хвост `/`, `.`, суффикс `.git`; `/tree/...`, `/blob/...`, `#...`, `?...` отпадают сами (берутся только два сегмента); схема `http(s)://` и `www.` не важны; регистр приводится к нижнему. Связь создаётся, **только если** `owner/name` есть в `repos` (без учёта регистра) **[А]**, как в ADR-007 шаг 1. `evidence = "<поле>:github.com/<owner>/<name>"` (поле: `comments|journal_ref|abstract|links`).
**`r2_links(papers, software)`**, R2, 0.95. Для каждого элемента `related_identifiers` со `scheme` (без учёта регистра) `doi` или `arxiv` и записи с непустым `repo_full_name`:
- DOI: `lower(trim)`, срезаются `https?://(dx\.)?doi\.org/` и `doi:`. DOI вида `10.48550/arxiv.<id>` считается arXiv id `<id>` (ТЗ §6.4, строка про S4-5).
- arXiv: срезаются `arxiv:` и `https?://arxiv.org/abs/`, хвост версии `v\d+`, `lower`.
- Совпадение: нормализованный DOI = нормализованный `papers.doi` **или** arXiv id = нормализованный `papers.arxiv_id`. Пустые и NULL значения с обеих сторон не склеиваются (пустой `arxiv_id` ≠ пустой identifier).
- `relation` не фильтруется **[А]**. Реестр не проверяется (Zenodo и так собирается по репозиториям реестра). `evidence = "<record_doi>:<relation>:<scheme>:<identifier>"`.
**`r3_links(papers, projects, insts)`**, R3, 0.5. Срабатывает, если выполнены оба условия:
1. `projects.name` как целое слово в `title + " " + abstract`, без учёта регистра (исключение ниже), по правилу `project_match.keyword_in_text`: граница `(?<![\w-])…(?![\w-])`, поэтому `ROOT` не срабатывает на `root-cause` и `rooted`. Пустое имя не срабатывает. Ключевые слова проекта не используются **[А]** (ТЗ: «название проекта»).
   Исключение (`name_in_text`, решение владельца 2026-12-15 по итогам H3): имя только из заглавных букв, где их не меньше двух
   (`ROOT`, `CMSSW`), ищется с учётом регистра, иначе `ROOT` находил «square root» и «Root Mean Square».
2. Хотя бы одна строка `authors[].affiliations[]` содержит `institution_name` того же `project_id` как целое слово (то же правило границ, без учёта регистра) **[А]**. Нет авторов, аффилиаций или институтов у проекта — связи нет.
- `repo_full_name = projects.repo_full_name`. `evidence = "name=<name>;inst=<institution_name>"`.
**`split_by_threshold(df, threshold=0.7) -> (links_df, review_df)`**: `confidence >= threshold` идёт в links, остальное в review. Граница 0.7 включительно попадает в links.

## 2. `platform/spark/link_entities.py` (новый)

**DDL** (`common.ensure_tables`, Iceberg, без партиций, как в ТЗ §6.3):
- `lake.silver.paper_repo_links(paper_key string, repo_full_name string, rule string, confidence double, evidence string, linked_at timestamp)`;
- `lake.silver.paper_repo_links_review(` те же колонки `, review_status string)`.
Ключ обеих таблиц `(paper_key, repo_full_name, rule)`.

**CLI**: `link_entities.py [--months all|YYYY-MM,...]`, по умолчанию `all`, как у gold-джобов. Других флагов нет.
**Источники**: `lake.silver.papers` (фильтр `--months` по `published_at`; статьи без `published_at` попадают только при `all`) и `lake.silver.software_records`. Реестр читается из CH по JDBC: `v_projects_current` (`status='active'`), `v_repos_current`, `v_project_institutions_current`, `v_institutions_current`. Массивы в запросы не тянуть (M4); `keywords` R3 не нужны.
**Функции** (по ним пишет тесты tester):
- `compute_links(papers, software, repos, projects, insts) -> (links_df, review_df)` = `split_by_threshold(unionByName(r1, r2, r3), THRESHOLD)`.
- `apply_links(spark, links_df, review_df, scope_keys_df) -> dict(links=N, review=M, deleted=K)`, где `scope_keys_df` = `[paper_key]` всех статей среза.

**Пересчёт заменой** (ADR-007): результат для статей среза — функция от (статья, реестр, software). Для каждой таблицы выполняется **один** `MERGE` (один коммит Iceberg) **[А]**. Источник MERGE:
1. новые строки, дедуплицированные по ключу (`row_number`, порядок `confidence desc, evidence asc`), `_op='upsert'`;
2. плюс существующие строки таблицы с `paper_key ∈ scope_keys` и без пары в новых строках (anti-join по ключу), `_op='delete'`.
- `paper_repo_links`: `MATCHED AND _op='delete'` → `DELETE`; `MATCHED` → обновить `confidence, evidence` (`linked_at` остаётся прежним **[А]**); `NOT MATCHED AND _op='upsert'` → `INSERT` c `linked_at=current_timestamp()`.
- `_review`: так же, но строки на удаление берутся только из строк с `review_status='pending'` **[А]**: решения `accepted|rejected` человека не удаляются. `MATCHED` обновляет только `confidence, evidence`, а `review_status` не трогается. `INSERT` идёт с `review_status='pending'`.
- Идемпотентность: повторный запуск с тем же входом не меняет ни одной строки (кроме снапшота Iceberg). Статья вне среза не затрагивается.
- Реестр пуст (нет проектов и репозиториев): R1 и R3 дают 0 строк, R2 работает. В stdout пишется `warn: empty registry`, код 0. Ошибка JDBC или Iceberg даёт исключение и код 1.
- stdout: `Merged links=N review=M deleted=K`, последняя строка `rows_out=<N+M>` (N и M — строки нового результата).

## 3. DQ: набор `silver_links` (`dq_run.py`, `thresholds.yaml`)

Уровень `error`. Таблицы `silver_paper_repo_links`, `silver_paper_repo_links_review`, `silver_papers` (в `load_table` → `lake.silver.*`). Без базы числа строк; в `thresholds.yaml` добавить `silver_links: {}`. Проверки для обеих таблиц со суффиксом `@<table>`, по всей таблице:
- из ТЗ §8.3: `range:confidence[0,1]`; `in_set:rule` ∈ `R1,R2,R3`; `fk:paper_key->silver_papers` (anti-join, NULL `paper_key` тоже нарушение); `pattern:repo_full_name` `^[a-z0-9_.-]+/[a-z0-9_.-]+$`;
- **[А]**: `unique:paper_key,repo_full_name,rule`; `range:confidence>=0.7@links`, `range:confidence<0.7@review`; `in_set:review_status` ∈ `pending,accepted,rejected`.
Присутствие `silver_papers` в наборе не должно включать baseline-логику `silver_papers` для этого набора: `prev_rows` используется только проверкой `silver_papers`. Если сейчас это не так, coder-2 изолирует логику, не меняя поведение `silver_papers`.

## 4. Gold v1

**`silver_to_gold_impact.py`**: чистая функция `build_impact(papers, links, repo_slugs, releases, events, insts_all) -> DataFrame` с колонками `dm_hep_software_impact` без `updated_at`. `main()` только читает и пишет. CLI `--months` не меняется.
- `links` = `lake.silver.paper_repo_links` с фильтром `confidence >= 0.7` (повторно, на всякий случай). `_review` **не** используется (решение владельца 3). `project_slugs` из `enrich_projects` в v1 **не** используются.
- Репозиторий переводится в проект через `repo_slugs` (`[repo_full_name, project_slug]` из реестра CH, lower) **[А]**, а не через `silver.repos.project_slug`. Связи с репозиторием вне реестра отбрасываются.
- `month` = месяц `papers.published_at`. Статьи без `published_at` не учитываются.
- `linked_papers` = `countDistinct(paper_key)` по `(project_slug, month)`: статья со связями R1 и R2 на один проект или на два его репозитория считается один раз.
- `cited_total` = `sum(coalesce(cited_by_count, 0))` по **различным** статьям этой пары.
- `releases` = число строк `silver.releases` репозиториев проекта с `published_at` в этом месяце (пререлизы тоже считаются **[А]**).
- `activity_events` = число строк `silver.code_events` репозиториев проекта по месяцу `created_at` (до C6/S6 обычно 0).
- `top_institutions` = до 5 названий институтов реестра (`v_institutions_current.name`, любые, не только проекта), которые как целое слово входят в аффилиации авторов связанных статей пары. Ранжирование: по числу различных статей desc, затем по имени asc **[А]**. Нет совпадений — `[]`.
- Строки: объединение пар `(project_slug, month)` из трёх источников (статьи, релизы, события); отсутствующие метрики = 0 **[А]**. `--months` фильтрует все три источника.
- Запись: через stage и `ch_insert_json` (Array по JDBC не пишется), затем `REPLACE PARTITION` по каждому месяцу результата. Месяцы среза **без** строк (для `all` — месяцы, которые уже есть в целевой таблице) получают `ALTER TABLE … DROP PARTITION` **[А]**: иначе после удаления связи остаётся старая строка.
- Детерминизм: при одинаковом входе всё, кроме `updated_at`, совпадает. Проверка на стенде:
  `SELECT count(), groupBitXor(cityHash64(project_slug, month, linked_papers, cited_total, releases, activity_events, top_institutions)) FROM dm_hep_software_impact`.
**`silver_to_gold_trends.py`**: чистая `build_trends(papers, links) -> DataFrame`. `papers_with_code` = число статей группы, у которых есть хотя бы одна строка в `paper_repo_links` с `confidence >= 0.7`; вместо `repo_links` используется semi-join по `paper_key`. Остальное и запись по JDBC (массивов нет) не меняются; удаление пустых месяцев сделать так же, как в impact **[А]**. Контрольная сумма из ТЗ §8.2.
**ClickHouse**: колонки обеих витрин уже есть в `01_tables.sql`, DDL и `03_views.sql` **не меняются**.

## 5. `platform/etl/steps.sh`

- `step_link_entities() { spark_job "$JOBS_DIR/link_entities.py" "$@"; }`: ветка `skip` удаляется.
- `step_dq_silver`: значение по умолчанию `${DQ_SILVER_SUITES:-silver_papers,silver_code,silver_links}`.
- DAG, Makefile и compose не меняются (`link_entities` уже стоит между `enrich_projects` и `dq_silver`).

## 6. Карточки, порядок, готовность

| Карточка | Кто | Файлы | Готово, когда |
|---|---|---|---|
| K1 связывание | coder-2 | `platform/spark/{link_rules,link_entities,common}.py`, `platform/dq/{dq_run.py,thresholds.yaml}`, `platform/etl/steps.sh` | `py_compile` по всем файлам; `pytest platform/spark` зелёный (старые тесты без правок) |
| K2 gold v1 | coder-2 | `platform/spark/{silver_to_gold_impact,silver_to_gold_trends}.py` (`platform/clickhouse/*` только при найденном расхождении, через оркестратора) | то же |
| K3 тесты | tester | `tests/spark/test_link_*.py`, `tests/spark/test_gold_v1*.py`, `tests/spark/test_dq_silver_links*.py`, правка `tests/test_steps_sh.py` и `tests/test_s4_wiring_contract.py` под новый контракт, фикстуры в `tests/fixtures/links/` | раздел 7 зелёный по реальному запуску |
| K4 оценка | tester | `scripts/eval_links.py`, `evals/g1/links_labeled.csv` (только заголовок `paper_key,repo_full_name,rule,label,note`), `docs/benchmarks/links-precision.md` (шаблон «ожидает разметки») | `eval_links.py --labels <csv> --out <md>`: precision по каждому правилу = `label=1 / (label∈{0,1})`; n/a при 0 строк; код 2 при битом CSV; проверено на синтетическом CSV из `tests/fixtures/links/` |

Порядок: K1 → K2 (тот же кодер; K2 зависит только от DDL из §2). K3 и K4 идут параллельно с K1 по этой спеке, прогоняются после K1+K2. Затем критик. Разметку ~100 пар и precision делают на стенде владельца (T1/T2), не в этом срезе.

## 7. Сценарии для тестера (мини-DataFrame, без CH; Iceberg-тесты пропускаются без jar)

- **R1, +:** ссылка в `comments`; `https://www.GitHub.com/Root-Project/ROOT.git` → `root-project/root`; `…/root/tree/v6-30/README` и точка в конце предложения; ссылка в `links[].url`; в `journal_ref`.
- **R1, −:** репозиторий не из реестра; `gitlab.com/root-project/root`; `github.com/root-project` (один сегмент); пустые поля и NULL. Две ссылки на один репозиторий дают одну строку.
- **R2, +:** совпадение по DOI с разным регистром и `https://doi.org/`; совпадение по arXiv `arXiv:2301.01234v2` ↔ `2301.01234`; DOI `10.48550/arXiv.2301.01234` ↔ `arxiv_id`.
- **R2, −:** у статьи `arxiv_id=''`/NULL и identifier `''`; `scheme=url`; `repo_full_name=NULL` у записи; другой DOI.
- **R3, +:** «ROOT» в заголовке и «CERN, Geneva» в аффилиации при `CERN` у проекта; имя в аннотации; регистр не важен для
  имени со строчными буквами («AWKWARD» при `Awkward`), а для имени из заглавных важен («root», «square root», «Root Mean Square» при `ROOT` — нет). Строка уходит в `_review` (0.5).
- **R3, −:** `root-cause` / `rooted`; имя есть, аффилиация не та (институт другого проекта); аффилиация есть, имени нет; авторов нет.
- **split:** 0.7 → links, 0.69 → review; результат детерминирован.
- **link_entities (Iceberg):** повторный запуск не меняет строки обеих таблиц; связь пропала → удалена из links; review `accepted` пережил пересчёт, а `pending` без пары удалён; статья вне `--months` не тронута; дубли в источнике не валят MERGE; последняя строка `rows_out=N`.
- **DQ `silver_links`:** чистые таблицы зелёные; `confidence=1.2`, `rule='R9'`, сиротский `paper_key`, `Owner/Repo` в верхнем регистре дают по одному нарушению и код 1.
- **gold v1:** фикстура на 2 проекта × 3 месяца. **Пять пар (проект, месяц) сверяются с ручным подсчётом** (ожидаемые значения записаны в тесте литералами): `linked_papers`, `cited_total`, `releases`, `activity_events`, `top_institutions`. Связи из `_review` и с confidence < 0.7 не считаются; статья с двумя связями считается один раз; есть месяц только с релизами. `papers_with_code` в trends считается по связям. Два вызова `build_*` дают равные результаты без `updated_at`.
- **steps.sh:** `link_entities` вызывает `spark-submit`; `rows_out` пробрасывается; по умолчанию `dq_silver` получает `silver_papers,silver_code,silver_links`.

## 8. Риски

- R3 по полному имени (`name`) может почти не срабатывать, если в реестре длинные имена («ROOT Data Analysis Framework»). Тогда R3 = n/a в precision.
- Сравнение аффилиаций с институтами по подстроке: «CERN» не найдётся в «European Organization for Nuclear Research». Без ROR в статьях лучше не сделать.
- `top_institutions` по институтам реестра (не по сырым аффилиациям) пуст для статей без участия институтов реестра.
- `_op='delete'` в источнике MERGE: проверить ветку `WHEN MATCHED … DELETE` на повторном прогоне (урок И1: первый MERGE ветку `MATCHED` не проверяет).
- Смена gold с `project_slugs` на связи меняет цифры `dm_hep_software_impact` против v0. Это ожидаемо, панель Grafana не меняется.

## 9. Вопросы владельцу

1. R3: сравнивать только `name` проекта или ещё `slug` и `keywords` (как в ADR-007)? Предложение [А]: только `name`.
2. `top_institutions`: институты реестра (предложение [А]) или топ сырых строк аффилиаций?
3. `releases` в витрине: считать пререлизы (предложение [А]: да)?
4. Кандидаты для разметки ~100 пар: выгружать на стенде запросом из runbook (`paper_repo_links ∪ _review`, по 20+ на правило) — подходит?
