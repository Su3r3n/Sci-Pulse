# S4, срез 1 (C4, C5, P5): спецификация для исполнителей

Архитектор (opus), 2026-12-11. База: ветка `claude/upbeat-goodall-bw07ld` @ `9240e4a`. Источники: `wave2-plan.md` (разд. 1 C4/C5/P5, разд. 2 «Ключи и subjects», «Silver DDL», «DQ»), `HANDOFF.md` (m8, MERGE `OR`), `contracts/*.avsc`.
Срез делается **без Docker и сети**: `go test -race ./...`, `pytest platform/spark`, `pytest tests`. **[А]** означает решение архитектора: в ТЗ его нет. Оспорить можно у оркестратора, кодеры между собой его не меняют. Контракты `contracts/*.avsc` не меняются.

## 1. Контракты Go (coder-1)

**source.RawRecord**: добавляются два поля, остальные не меняются.
- `Kind string`. Для github это `"repo"` или `"release"`, для zenodo `"record"`, для статей пусто.
- `FetchReason string`. Код DLQ для ошибки загрузки одной записи (`"http_404"`). Ставится вместе с `ParseError`.

**pipeline** (`types.go`, `pipeline.go`, новые `mapper_github.go`, `mapper_zenodo.go`):
- Константы: `ReasonHTTP404 = "http_404"`, `DLQTopicCode = "dlq.code"`, полные имена записей `RecordRepoSnapshot = "org.scipulse.v1.RepoSnapshot"`, `RecordRelease`, `RecordSoftware = "org.scipulse.v1.SoftwareRecord"`.
- `RawTopicFor(source) string`: `github` → `raw.code.github`, `zenodo` → `raw.code.zenodo`, `gharchive` → `raw.code.events`, иначе `RawTopicForSource(source)`. `RawTopicForSource` не меняется.
- `DLQTopicFor(rawTopic) string`: `raw.code.*` → `dlq.code`, иначе `dlq.papers`.
- Go-типы `RepoSnapshot`, `Release`, `SoftwareRecord`, `RelatedIdentifier` с тегами `avro:` по контрактам (timestamp-millis → `time.Time`, как у `Paper`).
- `RouteResult` получает поля `Record any` (`*RepoSnapshot | *Release | *SoftwareRecord`), `RecordName string` и `Source string`. Поле `Paper` остаётся, путь статей не меняется. Для DLQ-результата `Topic` = DLQ-топик (как сейчас).
- `Process(raw, now)`: если `raw.Source ∈ {github, zenodo}`, вызывается `processCode`, иначе работает прежний код. В `processCode` при `FetchReason != ""` получается DLQ (`stage=fetch`, `reason=FetchReason`, `original_topic=RawTopicFor`, `original_key=raw.ID`), при ошибке маппинга — DLQ по коду маппера. Ключи Kafka: `repo_full_name` (снапшот и релиз), `record_doi`.
- Маппинг github, `Kind=repo`: `full_name` → `repo_full_name` (пустое → `missing_source_id`). `stargazers_count`, `forks_count`, `open_issues_count`, `archived` переносятся как есть. `pushed_at` (null или непарсящийся → `parse_error`, stage `map`) **[А]**. `snapshot_at = raw.Fetched`.
- Маппинг github, `Kind=release`, Body = один элемент массива: `repo_full_name` берётся из `url` по `/repos/([^/]+/[^/]+)/releases/` (нет → `parse_error`). `tag=tag_name` (пустой → `missing_source_id`), `name`. Если `published_at` null (черновик), получается `missing_published_at`. `prerelease`, `fetched_at = raw.Fetched`.
- Маппинг zenodo, один hit: `record_doi = doi` (нормализуется так же, как DOI статей; пустой → `missing_source_id`, не по шаблону → `bad_doi`). `concept_doi = conceptdoi`, `version = metadata.version`. `title = metadata.title` (пустой → `missing_title`). `published_at = metadata.publication_date` (`YYYY-MM-DD`; пустой → `missing_published_at`). `related_identifiers[] = {relation, scheme, identifier}`, где `relation` — строка `relation` или `relation_type.id` (поддержать оба формата API) **[А]**. `repo_full_name` берётся из первого `identifier`, совпавшего с `githubURLRegex`: только `owner/name`, хвосты `/tree/...` и `.git` отрезаются. Нет совпадения → null.

**sink**:
- Копии схем `sink/schemas/{repo_snapshot,release,software_record,code_event}.v1.avsc` побайтно равны `contracts/`. Встраиваются через `//go:embed`.
- `SubjectFor(topic, recordName string) string`: для `raw.code.github` возвращает `topic + "-" + recordName` (TopicRecordNameStrategy), иначе `topic + "-value"`. Это даёт `raw.code.github-org.scipulse.v1.RepoSnapshot` / `.Release`, `raw.code.zenodo-value`, `raw.code.events-value`.
- Интерфейсы `BatchItem` и `Sink` **не меняются**. `ProduceBatch` обрабатывает три ветки. `Paper != nil` — прежний путь. `Record != nil` — схема берётся по `RecordName`, subject по `SubjectFor`; ошибка кодирования записи уходит в `DLQTopicFor(Topic)` с `schema_error` и `source=res.Source`. `DLQ != nil` — топик `res.Topic`, subject `res.Topic + "-value"`. Ошибка SR или сети по-прежнему валит батч целиком.
- `EnsureSchemas(ctx, sr, sources)`: для статей всё как сейчас. Для `github` регистрируются оба subject TopicRecordName и `dlq.code-value`, для `zenodo` — `raw.code.zenodo-value` и `dlq.code-value`.

**runner**: `IncValid` считается при `res.Paper != nil || res.Record != nil`. Больше в runner ничего не меняется.

**source/github.go**: `NewGitHubSource(GitHubConfig{BaseURL, Token, Offline, Cache cache.Store, ETags ETagStore, Limiter *ratelimit.TokenBucket, Budget *ratelimit.BudgetTracker, DailyBudget *int, Metrics, Logger, Now func() time.Time})`. Здесь `ETagStore interface{ GetETag(ctx, url) (state.ETagEntry, bool, error); SaveETag(ctx, state.ETagEntry) error }`.
- На каждый репозиторий `job.Repos` идут запросы `GET {base}/repos/{full}`, затем `GET {base}/repos/{full}/releases?per_page=100`, затем `&page=2`, `&page=3`… пока страница полная (100 релизов), не больше 10 страниц (решение владельца 2026-12-15; было: только первая страница **[А]**, у rucio ровно 100 релизов). Каждая страница кешируется со своим ETag; URL первой страницы прежний. Релизы запрашиваются, только если репозиторий ответил 200 или 304. Общая задача с пустым `Repos` онлайн не делает запросов и завершается без ошибки.
- Заголовки: `Accept: application/vnd.github+json`, `X-GitHub-Api-Version: 2022-11-28`, `User-Agent: scipulse-harvester`, `Authorization: Bearer <GITHUB_TOKEN>`, если токен задан (без токена в лог пишется warn, сбор идёт дальше). Токен не логируется.
- ETag. `If-None-Match` ставится, только если в `http_etags` есть непустой ETag **и** в живом кэше лежит тело для этого URL (`Cache.Get("github", url)`) **[А]**.
  - **200:** `Cache.Put`, `SaveETag{url, etag, 200, now}`, `Budget.Consume(…, 1, DailyBudget)`.
  - **304:** бюджет **не** трогается, `SaveETag{…, 304, now}`. Тело берётся из кэша и эмитится заново с новым `Fetched`. Так снапшот получается ежедневным, а ETag можно сохранять до ack без потери данных.
  - **404:** бюджет тратится. Эмитится `RawRecord{Kind:"repo", ID:full, Body:тело, FetchReason:"http_404", ParseError}`, затем следующий репозиторий.
  - **429, 503, а также 403 с `Retry-After`:** до 5 повторов. 403 с `X-RateLimit-Remaining: 0` и прочие не-2xx дают `sendFatal`.
  - Для каждого ответа, включая 304, вызывается `IncHTTPRequest("github", code)`. Из `X-RateLimit-Remaining` выставляется `SetBudgetRemaining("github", n)`.
- Темп: `NewTokenBucket(GITHUB_RATE_LIMIT=1, 5)` **[А]** (3600 запросов/ч при лимите 5000). Курсор: `Cursor = Fetched` в формате RFC3339 UTC. `OrderedCursor() = false`, `Job.Since` не используется.
- Офлайн: файлы `data/cache/github/NN_*.json`, тело ответа как есть, тип определяется по содержимому. JSON-массив — релизы. Объект с `full_name` — репозиторий. Объект с `message:"Not Found"` — `http_404` с пустым `ID`. Всё остальное и нечитаемое — `ParseError` (`parse_error`).
- Env: `GITHUB_BASE_URL` (`https://api.github.com`), `GITHUB_TOKEN`, `GITHUB_RATE_LIMIT` (1), `GITHUB_DAILY_BUDGET` (0, без потолка).

**source/zenodo.go**: `GET {ZENODO_BASE_URL=https://zenodo.org/api}/records?q=<q>&size=<ZENODO_PAGE_SIZE=25, не больше 25: анонимный Zenodo на size>25 отвечает 400 (H2, 2026-12-15)>&sort=mostrecent`, страницы идут по `links.next`.
- Запрос для каждого репозитория: `q=related.identifier:"https://github.com/<full>"` (синтаксис проверен на живом API в H2; с курсором `AND updated:["<since>" TO *]`, дата обязательно в кавычках). При наличии курсора добавляется ` AND updated:[<Since> TO *]`. Пустой `Repos` онлайн — без запросов.
- Темп `ZENODO_POLITE_DELAY` (1 с, меньше нельзя), повторы 429/503 как у INSPIRE, плюс 502/504 и таймаут запроса (H2, 2026-12-15: Zenodo отвечал 3–30 с и однажды 504). `RawRecord`: один hit, `ID = doi`, `Cursor = hit.updated`, `Kind = "record"`.
- Офлайн: `data/cache/zenodo/NN_*.json` — страница поиска как есть, нечитаемая страница даёт одну запись с `ParseError`.

**main.go**: в `buildSources` добавляются ветки `github` и `zenodo`, сигнатура получает `etags ETagStore` (передаётся `store`). Новые env идут в `appConfig`. `--sources` по умолчанию не меняется **[А]**. `docs/sources.md`: строки github и zenodo заполняются; gharchive остаётся «S6».

## 2. Контракты Spark и DQ (coder-2)

**`platform/spark/avro_router.py`** (новый, чистые функции):
- `split_wire(df)` добавляет к df столбцы `magic` (байт 1), `schema_id` (`conv(hex(substring(value,2,4)),16,10)` → int), `payload` (`substring(value,6)`).
- `Resolver = Callable[[int], str]` — id схемы → writer-схема JSON; на ошибку бросает исключение.
- `sr_resolver(base_url, timeout=10) -> Resolver`: `GET {base}/schemas/ids/{id}` → `["schema"]`, с кэшем. В main URL берётся из env `SCHEMA_REGISTRY_URL`.
- `record_full_name(schema_json) -> str`.
- `decode_records(df, resolver) -> dict[str, DataFrame]`. Ключ — полное имя записи. В значении декодированные поля плюс `topic, partition, offset, kafka_ts`.
  - Разные id одного имени (версии схемы) декодируются каждый своей writer-схемой и объединяются через `unionByName(allowMissingColumns=True)`. Этим закрывается **m8**.
  - `from_avro(..., {"mode":"PERMISSIVE"})`: строки, которые не декодировались, отбрасываются, в stdout пишется `skip: undecodable id=<id> rows=N` **[А]**.
  - `magic != 0` или длина < 6: `skip: bad_frame rows=N`.
  - Ошибка резолвера пробрасывается дальше: код 1, watermark не двигается.
- Тесты обходятся без SR: резолвер подменяется словарём `{id: schema_json}.__getitem__`.

**`bronze_to_silver.py`**:
- `main()` собирает ввод-вывод и вызывает `process_batch(spark, bronze_df, resolver, repo_slugs) -> dict[table, rows]`.
- Фильтр bronze: `topic` начинается с `raw.papers.` или `raw.code.`, и `length(value) > 5`.
- Маршрут (топик + имя записи):
  - `raw.papers.*` + Paper → `silver.papers`;
  - `raw.code.github` + RepoSnapshot → `repos`, + Release → `releases`;
  - `raw.code.events` + CodeEvent → `code_events`;
  - `raw.code.zenodo` + SoftwareRecord → `software_records`;
  - всё остальное: `skip: unrouted topic=… record=… rows=N`.
- Порядок: papers, затем 4 таблицы кода, затем watermark. Один watermark `bronze_to_silver`, как сейчас. `rows_out` = число строк батча.
- `PAPER_V1_SCHEMA_FALLBACK` и `load_paper_schema` удаляются. В файле остаётся **один** `MERGE INTO lake.silver.papers`: тест `test_silver_merge.py` вырезает первый MERGE регуляркой.
- `repo_slugs` — DataFrame `[repo_full_name, project_slug]` из CH (`v_repos_current` ⋈ `v_projects_current`, как в `enrich_projects.py`). В тестах он передаётся параметром.

**MERGE `OR` (paper_merge.py)**:
- `dedup_batch(norm, resolve_keys=True)`: с `False` не пересчитывает `paper_key`.
- Новая `attach_silver_keys(norm, silver) -> norm`: `paper_key = coalesce(ключ silver по paper_key, min(ключ по doi), min(ключ по arxiv_id), paper_key)`.
- В джобе: `resolve_paper_keys` → `attach_silver_keys` → `dedup_batch(resolve_keys=False)` → `MERGE … ON t.paper_key = s.paper_key` (без `OR`). Если в silver уже есть дубли, совпадение идёт ровно с одной строкой (по `min`), и проверка кардинальности не падает.

**`platform/spark/code_silver.py`** (новый): `merge_repos(spark, df, repo_slugs)`, `merge_releases(spark, df)`, `merge_code_events(spark, df)`, `merge_software(spark, df)`. Каждая сначала дедупит батч (`row_number` по ключу, порядок по `desc`), затем выполняет `MERGE … ON` равенство ключей и возвращает число строк источника. `repo_full_name` = `lower(trim())` **[А]**.

| Таблица | Ключ | Дедуп по | MATCHED |
|---|---|---|---|
| `repos` | `(repo_full_name, snapshot_date = to_date(snapshot_at))` | `snapshot_at, offset` | все метрики из s; `project_slug = coalesce(s, t)` |
| `releases` | `(repo_full_name, tag)` | `fetched_at, offset` | если `s.fetched_at >= t.fetched_at` |
| `code_events` | `event_id` | `replayed_at, offset` | только `NOT MATCHED INSERT` |
| `software_records` | `lower(record_doi)` | `kafka_ts, offset` | все поля из s |

**DDL** (`common.ensure_tables`, Iceberg, столбцы как в плане):
- `repos` … `PARTITIONED BY (months(snapshot_date))`;
- `code_events` … `PARTITIONED BY (days(created_at))`;
- `releases` и `software_records` без партиций **[А]**;
- `related_identifiers array<struct<relation:string,scheme:string,identifier:string>>`, `type string`.

**DQ (`dq_run.py`, `thresholds.yaml`)**: набор `silver_code` уровня `error`, таблицы `silver_repos, silver_releases, silver_code_events, silver_software_records` (в `load_table` → `lake.silver.*`). Проверки:
- `unique:repo_full_name,snapshot_date` (из ТЗ);
- **[А]**: `unique:repo_full_name,tag`, `unique:event_id`, `unique:record_doi`, `not_null:repo_full_name` (repos, releases), `range:stars,forks,open_issues>=0`.

Без базы по числу строк. В `thresholds.yaml` добавляется `silver_code: {}`. В `steps.sh` значение по умолчанию становится `DQ_SILVER_SUITES=silver_papers,silver_code`.

**Прочее у coder-2**:
- `conftest.py`: `SPARK_AVRO_JAR` (env или `/opt/spark/jars/spark-avro*.jar`), флаг `HAS_AVRO`; `spark.jars` — все найденные jar через запятую.
- compose: в `x-spark-env` добавить `SCHEMA_REGISTRY_URL`, в сервис `harvester` — `GITHUB_TOKEN: ${GITHUB_TOKEN:-}` (compose целиком у coder-2, чтобы не править файл вдвоём **[А]**).

## 3. Карточки, порядок, готовность

| Карточка | Кто | Файлы | Готово, когда |
|---|---|---|---|
| K1 C4+C5 | coder-1 | `internal/{source/{source,github,zenodo}.go, pipeline/{types,pipeline,mapper_github,mapper_zenodo}.go, sink/sink.go, sink/schemas/*, runner/runner.go}`, `cmd/harvester/main.go`, `docs/sources.md`, свои `*_test.go` в этих пакетах | `go vet`, `go test -race ./...` зелёные (старые тесты без правок); `--once --offline --sources github,zenodo` на фикстурах T1 валиден до кодирования (проверяется тестом sink на kfake) |
| K2 P5 | coder-2 | `platform/spark/{avro_router,code_silver,bronze_to_silver,paper_merge,common,conftest}.py`, `platform/dq/*`, `platform/etl/steps.sh`, `docker-compose.yml` | `pytest platform/spark` зелёный при `ICEBERG_JAR` и `SPARK_AVRO_JAR`; `python -m py_compile` по всем файлам |
| K3 T1 | tester | `data/cache/{github,zenodo}/0*_*` | Фикстуры по форматам API: github `01_repo_*.json`, `02_releases_*.json`, `03_not_found.json`, `04_corrupt.json`; zenodo `01_records.json` (≥2 hit, один со ссылкой на GitHub), `02_invalid_records.json` (нет doi; нет title), `03_corrupt.json` |
| K4 тесты | tester | `tests/go_probes/*`, `tests/spark/*`, `tests/test_*.py`, `docs/runbook.md` (разбор `dlq.code`) | Раздел 4 зелёный |

Порядок: сначала K3 (короткая). Затем параллельно K1 и K2: они связаны только контрактами выше, P5 не ждёт C4, Avro-байты для тестов делает `to_avro`. Затем K4, затем критик.

## 4. Сценарии для тестера

- **Go, основной путь:** golden-маппинг repo, release и zenodo (поля, ключи, subject через `SubjectFor`). Копии схем в `sink/schemas` побайтно равны `contracts`.
- **Go, ETag (httptest + memory store):**
  - 200 сохраняет ETag, бюджет +1;
  - второй запрос несёт `If-None-Match`, 304 не меняет бюджет, `harvester_http_requests_total{source="github",code="304"}` +1, запись эмитится из кэша;
  - без тела в кэше `If-None-Match` не отправляется.
- **Go, границы:** пустой `Repos` онлайн — 0 запросов; черновик релиза → `missing_published_at`; zenodo без GitHub-ссылки → `repo_full_name=null`; `/tree/v1` и `.git` отрезаются.
- **Go, ошибки:** 404 → `dlq.code`, reason `http_404`, stage `fetch`, `original_key=repo`, релизы не запрашиваются; 403 с `Remaining: 0` → Err, курсор не двигается; битая фикстура → `parse_error`. Путь статей (openalex, inspire) пишет в `dlq.papers` как раньше.
- **Spark:**
  - в `raw.code.github` есть оба типа (две схемы с разными id) → строки попадают в `repos` и `releases`;
  - две версии схемы Paper (id 1, id 2 с новым nullable-полем) декодируются обе;
  - неизвестный id → исключение;
  - `magic=1` → skip;
  - повторный батч и повторный прогон (сброс watermark) не меняют число строк ни в одной из 5 таблиц;
  - дубли в батче (`repos`: 2 снапшота за день) → одна строка, последняя;
  - MERGE OR: в silver две строки, совпадающие с одной записью (по doi и по arxiv), → MERGE не падает и обновляет ровно одну.
- **DQ:** чистые таблицы кода зелёные; дубль `(repo, snapshot_date)` → нарушение и код 1.

## 5. Риски

- Фикстуры собираются по документации API, не из живых ответов: в песочнице нет сети к `api.github.com` и `zenodo.org`. Живой прогон делается на стенде владельца.
- Синтаксис запроса Zenodo (`related.identifier`) и формат `relation` (legacy или InvenioRDM) нужно сверить с живым API.
- `spark-avro_2.12-3.5.3.jar` должен совпадать с версией pyspark в venv. Тест без jar пропускается, как Iceberg.
- `replay-dlq` читает только `dlq.papers`; `dlq.code` не переигрывается (вне среза).
- Повторная выдача из кэша на 304 даёт ежедневный поток релизов в Kafka. Объём малый, MERGE идемпотентен.

## 6. Вопросы владельцу

1. Можно ли записать фикстуры GitHub и Zenodo (`data/cache/{github,zenodo}`) с живого API на вашем стенде, или пока хватит синтетических по документации?
2. `--sources` по умолчанию: добавлять `github,zenodo` сейчас или после живой проверки на стенде (предложение **[А]**: после)?
