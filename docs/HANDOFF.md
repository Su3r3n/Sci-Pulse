# Записка для передачи работы: Волны 1 и 2 приняты и слиты в main (PR #6), Волна 3 слита (PR #7), релиз v1.0 опубликован

Файл для новой сессии Claude (и для людей). Читать вместе с `CLAUDE.md` (паттерн агентов), `README.md`,
`scipulse_part1_agents_plan.md`, `docs/plans/wave2-plan.md` (утверждённый план Волны 2) и `docs/reviews/wave2-s3-round*.md`.

## 0k. Итоги на 2026-12-24: приёмка v1.0 на чистом стенде пройдена, релиз v1.0 опубликован (читать первым, затем 0j, 0i ... 0)

- **README** переписан только на английском (для резюме): бейджи, Highlights, схема Mermaid, свёрнутая карта кода по файлам,
  стек, замеры, быстрый старт. Коммит `838dd72`.
- **PR #7** (`claude/upbeat-goodall-bw07ld` → `main`): CI зелёный (16 проверок), слит по команде владельца (merge-коммит `8a29267`).
- **Релиз:** тег `v1.0` на `8a29267`, [страница релиза](https://github.com/Su3r3n/Sci-Pulse/releases/tag/v1.0) на английском.
- **PR #8** (merge-коммит `f20aea2`): README исправлен по коду и отчёту chaos (идемпотентный продюсер вместо транзакций Kafka,
  потеря около 1000 синтетических событий в первом прогоне C3, сверка только по числу статей). Тег не двигали, в снимке `v1.0` старый README.
- **Красный CI проверен:** временная ветка без поля `title` в `paper.v1.avsc` уронила `contracts` (3 subject,
  `READER_FIELD_MISSING_DEFAULT_VALUE`), а также pytest, Go `common-go` и Spark; ветка удалена.
- **Docker Desktop не стартовал:** сломанные AF_UNIX-сокеты от 16.12 в `%LOCALAPPDATA%\Docker\run` (ошибка 1920, не удаляются ни
  `Remove-Item`, ни `fsutil`). Помогло переименование папки `run` владельцем. Кнопку «Reset to factory defaults» не нажимать.
- **Чистый стенд** (`make nuke` по команде владельца, рецепты `Makefile` вручную, `make` на стенде нет):
  - первый прогон H1: 13/16. Connect на холодном старте поднимался 161 с при окне healthcheck 150 с, поэтому `up --wait` упал,
    `connect-init` и harvester не стартовали, Grafana ещё не была готова; сид падал из-за Git Bash (`/r/...` → `R:/...`).
    Исправлено: `start_period: 120s` у `connect` (`docker-compose.yml`), `MSYS_NO_PATHCONV=1` и `pwd -W` в `scripts/h1_live_check.sh`;
  - повторно `nuke` и H1: **16/16 PASS** за 15 мин; оба прогона `scipulse_etl` `success`, 22 задачи `success` в `ops_pipeline_runs`;
    витрины `dm_research_trends` 5, `dm_hep_software_impact` 4, `live_papers_1m` 9; 10 правил Grafana `ok`, все `inactive`;
  - `make e2e` (офлайн-сбор + 8 шагов Spark): все шаги с кодом 0, 737 с;
  - короткий бенчмарк (`--steps 1000,5000,10000 --duration 30`): без насыщения, p95 506 / 536 / 543 мс, max lag 82 / 1160 / 3460.
- В Git Bash для `docker ... run ... bash /opt/etl/steps.sh` нужен `MSYS_NO_PATHCONV=1`, иначе путь внутри контейнера переписывается.
- Тестовый venv в scratchpad сломался (pytest не импортируется); пересоздан как `venv2`.

Осталось:
- замечания финального ревью (`docs/reviews/v1.0-final-review.md`): первая группа исправлена, В3 и В4 закрыты
  2026-12-26, открыты В5, С3, С4, С5 и мелочи;
- job `e2e` в GitHub Actions впервые пройден 2026-12-26 (run 51966150789, 9 мин); запускается вручную:
  `gh workflow run ci.yml --ref <ветка>`;
- видео записывает владелец.

## 0j. Итоги на 2026-12-17: S6, часть 1 — хвосты, GH Archive, CI, C3, большой объём (читать первым, затем 0i, 0h ... 0)

План S6: `docs/plans/wave3-s6-plan.md`, утверждён владельцем «утверждаю» по рекомендациям:
- GH Archive качаем за 24 ч;
- S6-B — в отдельном каталоге;
- MinIO остаётся, решение в ADR-009;
- секреты Airflow — в `.env`;
- e2e в CI только вручную;
- для проверки красного CI — временная ветка.

Исполнители: coder-1, coder-2 и tester (sonnet), критик (opus) — 3 прохода; стенд и замеры — оркестратор.

**Хвосты Волны 2** (таблица раздела 2 обновлена):
- S3-M1: `CatchUp` с маркером транзакции в хвосте (`KeepControlRecords` и `ReadCommitted`, тест на kfake).
- S3-M7: пул pgx (`HARVESTER_DB_MAX_CONNS`).
- C2-I2: проверка `--reason`.
- P6-I1: `(?U)`.
- CONSTRAINTS. Плагин Grafana передаёт таймаут на 3–4 с больше, поэтому `queryTimeout` 50. Все дашборды отвечают без ошибок.
- P2-I1: секреты только у scheduler. В `.env` стенда новые `AIRFLOW_FERNET_KEY` и `AIRFLOW_JWT_SECRET`, старый публичный ключ
  ротирован (`airflow rotate-fernet-key`); проверка `scripts/check_env.py`, в `up-full` она идёт первой.
- m8, MERGE `OR`, S3-M3 и S3-M6 оказались закрыты раньше.

**GH Archive (C6):**
- источник `gharchive`: одна задача на все репозитории реестра, курсор `YYYY-MM-DD-HH`;
- 404 старого часа пропускается, только если следующий час уже опубликован;
- кеш с ротацией 48 ч, `HARVESTER_BATCH_MAX_WAIT` (1 с);
- живьём: 23 часа за 45 с, кеш 107 МБ, пик ~15 МиБ;
- в реестре стенда 3 проекта, поэтому событий нашлось 2 — оба `root-project/root`, оба дошли до `live_code_1m`;
- час архива сейчас весит ~3,5 МБ, а не 50–150 МБ.

**C3 (S6-K):** 10 прогонов с посекундным учётом, потерь нет. ADR-010 — известное ограничение at-least-once.

**`bronze_to_silver` на большом объёме (S6-B):** 10k за 74 с, 100k за 823 с, 630k за 4 538 с.
- Найдены и исправлены три причины OOM: окно по NULL arXiv, всего 2 партиции на батч, кеш в куче.
- Подробности — в `docs/benchmarks/bench.md`.

**CI** (`.github/workflows/ci.yml`):
- Go с `-race`, pytest, тесты Spark в образе, совместимость схем в режиме FULL, импорт DAG, e2e по dispatch;
- на GitHub ещё не запускался;
- в `go.mod` harvester добавлен `kylelemons/godebug` (indirect), иначе с `GOWORK=off` пробы не собираются.

**Стенд:**
- рост `silver.papers` с 6 до 1310 (INSPIRE из C5) принят владельцем: `dq_run --accept-row-count --approved-by beish`;
- `scipulse_etl` зелёный, все 11 задач.

**Документы:** `docs/contracts.md`, ADR-008 (Р-9), ADR-009 (MinIO), ADR-010, runbook (C2-I2, P7-I2, GH Archive).

Следующее:
- README и отчёт;
- прогон CI на GitHub, временная ветка для красного CI;
- финальное ревью;
- проверка на чистом стенде — только по команде владельца;
- PR и тег `v1.0` — только по командам владельца.

## 0i. Итоги на 2026-12-16: S5 (нагрузка, chaos, тюнинг) сделан (читать первым, затем 0h, 0g, 0f ... 0)

PR #6 (Волна 2) слит в `main` 2026-12-16 (merge-коммит `2f96446`); работа идёт дальше в той же ветке `claude/upbeat-goodall-bw07ld`.
План S5: `docs/plans/wave3-s5-plan.md` (утверждён «да, по рекомендациям»: лимиты памяти можно поднимать только на время замера —
не понадобилось; хвосты Волны 2 → S6; CI → S6-4). Исполнители по `CLAUDE.md`: coder-1, coder-2, tester на sonnet; ревью и
живые прогоны — оркестратор.

- **loadgen** (`services/loadgen-go/internal/gen`): пейсер на token bucket, steady/burst, фон 40 соб/с, Avro `synthetic_event.v1`
  по schema id, метрики `loadgen_{offered,achieved}_rate`, `loadgen_sent_total`, `loadgen_produce_errors_total`; API §5.6
  (`POST` 202/409, `DELETE` 200 `{"stopped":bool}`, `GET /status`).
- **ClickHouse:** `synthetic_queue` (группа `ch_synthetic`, как в ТЗ §2.3; в плане сначала было `ch_bench` — исправлено) →
  `mv_synthetic_bench` → `bench_events` (`ingested_at = now64(6)`). Дашборд Benchmark (`scipulse-benchmark`), всего 5 дашбордов.
- **Бенчмарк** (`docs/benchmarks/bench.md`): 1k–25k соб/с без насыщения, на каждой ступени отправлено = сохранено, p95 0,5–0,9 с,
  p99 до 1,8 с, lag до 13 тыс. Лимиты памяти по умолчанию. S5-5: 3 консьюмера ухудшили p50/p95 почти вдвое → оставлен 1.
  Р-9: `ConsumerLagHigh` больше не смотрит на `ch_synthetic`, сумма через `clamp_min`.
- **Chaos** (`docs/benchmarks/chaos.md`, `chaos_log.csv`): C1–C5 PASS. Находки:
  1. первый C3 потерял ~1000 событий (блок Kafka engine при остановке ClickHouse), повтор — без потерь: **открыто для S6**;
  2. первый C5 — OOM harvester на живом INSPIRE (пачка 100 статей по ~1 МБ): **исправлено** — `HARVESTER_BATCH_MAX_BYTES`
     (8 МБ) в `runner.go` и `GOMEMLIMIT=96MiB` в compose, пик 93 МБ из 128;
  3. критерий восстановления и снимок silver в скриптах исправлены (lag ≤ поток за 1 с; `silver.papers` в сравнении).
- **Время `bronze_to_silver`:** 32–34 с на 8–16 строк (старт Spark), 211 с на 2574 строки INSPIRE; большой объём — в S6.
- **Заметка:** `go.work.sum` (незакоммиченная правка владельца до сессии) был случайно откатан исполнителем по моей инструкции;
  восстановлен командой `go list -m all` (go-tooling заново дописал суммы), в коммиты по-прежнему не входит.

Следующее: S6 (хвосты Волны 2 из раздела 2, потеря блока Kafka engine в C3, большой объём `bronze_to_silver`, CI S6-4,
GH Archive C6, README, релиз v1.0) — план S6 по команде владельца.

## 0h. Итоги на 2026-12-15: приёмка Волны 2 пройдена (затем 0g, 0f, 0e, 0d, 0c, 0b, 0a и 0)

По команде владельца «да, запускай», Windows-стенд (Docker Desktop, диск F:). `make` на стенде нет, поэтому выполнены рецепты
`Makefile` напрямую:
- `nuke`: `docker compose --profile core --profile full down -v --remove-orphans`, тома `scipulse_*` удалены (bind-mount `data/` остался).
- `up-full`: сборка `spark`, затем `up -d --build --wait`: 9,5 мин, все сервисы healthy, init-контейнеры вышли с кодом 0, событий OOM нет.
  Память после старта: airflow-api-server 953 из 1536 MiB (62%), dag-processor 249 из 384 MiB, connect 569 из 1024 MiB.
- Скрипт H1 на чистом стеке: **16/16 PASS** (включая новый `12a_seed_registry` и 10 правил в шаге 12). Оба прогона `scipulse_etl`
  (scheduled и ручной) `success`, все 11 задач `success`, 22 строки в `ops_pipeline_runs`.
- Витрины непустые: `dm_research_trends` 5, `dm_hep_software_impact` 4, `live_papers_1m` 9; `v_mart_freshness` свежий по всем трём.
- Grafana: 10 правил `health: ok`, все `inactive` (включая `MartStale`); 4 дашборда в папке SciPulse, все запросы панелей без ошибок
  под `grafana_ro`.

Не повторялись на чистом стеке (проверены раньше в H1–H4 и тестах): красный `dq_silver`, `ALTER DELETE` → `--repair`, двойной
бэкфилл, `replay-dlq` дважды, демон и `harvest` одновременно, `HarvesterDown`, новый проект за 60 с (список «только на стенде» плана Волны 2).

Следующее: PR `claude/upbeat-goodall-bw07ld` → `main` и слияние (только по команде владельца), затем Волна 3 (S5, S6).

## 0g. Итоги на 2026-12-15: решения владельца по хвостам Волны 2 (затем 0f, 0e, 0d, 0c, 0b, 0a и 0)

Владелец принял все рекомендации («по рекомендациям согласен»):
- **H3 закрыта с ограничением:** 48 пар вместо ~100, R1 только фикстуры (5/5), R2 кандидатов нет, R3 0.91 (39/43). Добор R1/R2 в Волне 3,
  если появится источник со ссылками на код (полные тексты, Zenodo со ссылками на статьи).
- **INSPIRE ищет только keywords** (`queryFor` в `internal/source/inspire.go`): topics как фразы по полному тексту давали ~6000 записей в неделю.
  Проект без непустых keywords задачи INSPIRE не получает (`hasSelector` в `internal/scheduler`), иначе он упал бы на общий запрос
  `primarch hep-ex`. Scope (курсор) прежний: slug проекта. OpenAlex по-прежнему фильтрует по topics. Спека C3 и `docs/sources.md` обновлены.
- **Релизы GitHub постранично:** `?per_page=100`, затем `&page=2…`, пока страница полная, не больше 10 страниц (1000 релизов, предупреждение
  `github release pages capped`). URL первой страницы прежний, кеш и ETag не теряются. Живой проход `github,zenodo` (17 репозиториев,
  без токена): rucio 5 страниц, acts и awkward по 3, cmssw упёрся в 10, `valid=2859`, ошибок нет.
- **`last_error` очищается после успешного прохода** (`finishJob` в `internal/runner/runner.go`, `ClearError` в `internal/state`): при сохранённом
  курсоре он переписывается (обновляются `last_success_at` и gauge успеха, чтобы `SourceStale` не горел у упорядоченного источника без новых
  записей), без курсора сбрасывается только `last_error`. Офлайн ничего не пишет. Живьём: у `zenodo/rucio` и `zenodo/xrootd` ошибка стёрта.
- **924 посторонние записи Zenodo** в bronze и silver не трогаем: удаление из bronze необратимо, в витрины они почти не попадают.
- **Скрипт H1 сидит реестр:** шаг `12a_seed_registry` (контейнер `python:3.12-alpine`, ключ из `.env`, в лог не пишется); проверен на стенде.
- **Пороги `thresholds.yaml`** (рост числа строк 50%, lookback 24 ч) подтверждены.
- Остальные открытые пункты таблицы раздела 2 (S3-M1, S3-M3, S3-M6/M7, C2-I2, P2-I1, P6-I1, P6-I2, P7-I2, m8, MERGE с `OR`, профиль
  `CONSTRAINTS` для `grafana_ro`, образ MinIO) переносятся в Волну 3.

Следующее: приёмка Волны 2 — пройдена, см. 0h.

## 0f. Итоги на 2026-12-15: C7 и мелкие правки кода

- **C7.** JMX-агент уже был в образе `connect` и отдавал `debezium_streaming_connected{server="cdc.registry"} 1`, Prometheus его собирал
  (job `connect`). Не хватало самого алерта: добавлено правило `CdcDisconnected` (`max(...) < 1`, 5m, noData → Alerting), правил стало 7 (после отложенных алертов ниже — 10). На стенде после reload: inactive, health ok.
- **P7-I1, C2-I1, S3-M2** закрыты (таблица раздела 2).
- **Отложенные из минимума S3 алерты и дашборды** (решение владельца «делай»): правила `SourceStale` (`time() - harvester_last_success_timestamp_seconds`
  > 7200, 10m, noData OK: на офлайн-стенде ряда нет, gauge выставляется только после успешного онлайн-прохода), `NoNewPapers`
  (`sum(increase(kafka_topic_partition_current_offset{topic=~"raw\\.papers\\..*"}[6h]))` < 1; «равно 0» через `< 1`, т.к. `increase` экстраполирует),
  `EtlRunFailed` (`v_etl_last_run`, status `failed`). Всего 10 правил ТЗ §9.2, шаг 12 скрипта H1 ждёт 10. Дашборды `research-trends`
  (`dm_research_trends`), `hep-software-impact` (`v_hep_software_impact`), `live-activity` (`dm_live_activity`, `v_repos_current`): все запросы
  проверены через Grafana под `grafana_ro`, панели открыты в браузере. На офлайн-стенде `NoNewPapers` поднимется, если 6 ч не было прогона DAG.
- На стенде во время проверки горел `MartStale` по `dm_live_activity` (свежесть 15 мин): живого потока статей нет, harvester офлайн, новые
  сообщения приходят только на прогонах DAG. С правками не связано.

## 0e. Итоги на 2026-12-15: H4 закрыта

Цель H4: срез снапшота OpenAlex (hep-ex), двойной прогон DAG `backfill_openalex`, сверка контрольных сумм.

Решения владельца (вопросы В1-В4 спеки part3): тема `topics.id:T10048` («Particle physics theoretical and experimental studies»),
`approved_by=beish` в первом прогоне. Месяц 2026-11 взять нельзя: снапшот выпущен 2026-10-14 (работ ноября в нём нет), с 2026 года
works лежат в `data/jsonl/works/` (старая раскладка `data/works/` заморожена), а партиции `updated_date` за месяц весят 185-325 ГБ
(весь снапшот 675 ГБ, на F: свободно 144 ГБ). Поэтому срез — два настоящих файла последней партиции
`updated_date=2026-10-14/part_0000.gz, part_0001.gz` (1,3 ГБ, 630 612 работ) в `data/backfill/openalex-2026-10-14/`, без фильтра месяца.
Команды в runbook, раздел «Бэкфилл OpenAlex».

Результат:
1. Прогон 1 (`approved_by=beish`): `files=2 lines=630612 bad=0 filtered_out=626822 invalid=50 candidates=3740 written=3740`;
   `dq_silver` 30 проверок без ошибок, `row_count_change` 6795 → 10529 (+55%) подтверждён. **`gold_trends` упал:** в ClickHouse `month`
   типа `Date` (с 1970-01-01), а в silver теперь статьи HEP 1950-1960-х (окно DQ с 1950) — JDBC: «Date(-365) should be between 0 and 65535».
   Исправлено: витрины trends и impact не берут статьи раньше `common.MART_MIN_DATE = 1970-01-01` (в silver они остаются), тест
   `test_marts_skip_months_before_1970`. `gold_trends` дозапущен вручную: 1010 строк.
2. Контрольные суммы после прогона 1: silver `checksum=10529:3211418518713715638`, `dm_research_trends`
   `count, groupBitXor(cityHash64(...)) = 1010:2877624048834036250`.
3. Прогон 2 (те же параметры, без `approved_by`): DAG success, `candidates=3740 written=0`, `row_count_change` 0%,
   **обе суммы совпали**. Идемпотентность бэкфилла подтверждена живьём (P7-live).
4. `scipulse_etl` после бэкфилла: success, `enrich_projects` 10529, `link_entities` 48 (R1 5 из фикстур, R3 43, +5 новых R3 без
   разметки), gold_impact 106. Для H3 OpenAlex почти ничего не добавил: ссылок на GitHub в аннотациях нет, R1/R2 по-прежнему из фикстур.

5 новых кандидатов R3 размечены (решение владельца): 4 верные, 1 неверная — «SQUARE ROOT𝑠» в заголовке OpenAlex (так записан √s),
то самое ограничение правила для заголовков в верхнем регистре. Разметка 48 пар: **R1 1,00 (5/5), R2 n/a, R3 0,91 (39/43)**, без фикстур R3 0,89 (33/37).

Открыто: R1/R2 для H3 нужны другие источники (полные тексты, Zenodo со ссылками на статьи).

## 0d. Итоги на 2026-12-15: H3 в процессе

Цель H3: ~100 пар статья-репозиторий (по 20+ на правило R1-R3) из `paper_repo_links ∪ _review`, разметка 1/0, затем `scripts/eval_links.py`.
С реестром из 3 проектов без институтов кандидатов было 4 (все R1 из офлайн-фикстур), R3 не срабатывал вовсе (институтов 0).

Сделано (решение владельца «расширить сид»):
1. `reference/seed_registry.py`: базовые проекты §4.3 те же (repos не менялись), но ключевые слова узкие (`ROOT`, `Rucio`, `XRootD`),
   тематики пустые, у проектов институты (`CERN`, `Fermilab`, `SLAC`). Флаг `--extended` добавляет 14 проектов HEP-софта (Geant4, CMSSW, pyhf,
   uproot, Awkward Array, coffea, Combine, ACTS, hls4ml, Delphes, MadAnalysis 5, SModelS, zfit, HEPData; репозитории проверены на GitHub,
   канонические имена) и институты в написании INSPIRE (`Princeton U.`, `Zurich U.`, ...), иначе R3 их не найдёт. Повторный запуск обновляет
   существующий проект через PATCH. Тесты `tests/test_seed_registry_extended.py`. Применено на стенде: 17 проектов, 8 институтов, 20 связей.
   Запуск: `SEED_URL=http://127.0.0.1:8080 REGISTRY_API_KEY=... python reference/seed_registry.py --extended`.
2. **Почему тематики пустые:** источник INSPIRE по спеке C3 строит запрос проекта как `("kw" or ... or "topic" ...)` по полному тексту;
   тематика `hep-ex` и слова `HEP`, `C++` давали ~6000 записей в неделю на проект. **Решено 2026-12-15 (0g):** Topics из запроса INSPIRE исключены.
3. **OOM harvester на INSPIRE (исправлено):** страница из 100 записей со списками авторов коллабораций весила до 32 МБ (и ещё обрезалась
   лимитом чтения 32 МБ); при `mem_limit 128m` harvester убивался (exit 137, событие `oom` в Docker). `INSPIRE_PAGE_SIZE` по умолчанию 25;
   после правки проход INSPIRE за 30 дней (`INSPIRE_INITIAL_LOOKBACK=720h`) и Zenodo по 17 репозиториям: exit 0, `valid=1201`.
4. Пробы тестера `tests/go_probes/source_code_probe_test.go.tmpl` обновлены под проверенный живьём контракт Zenodo (size 25, дата курсора
   в кавычках): правки H2 их ломали, а на Windows пробы не запускаются (`go test -race` требует cgo). Без `-race` все 41 проба зелёные.

Результат на стенде: silver 6795 статей, `link_entities` 58 связей: **R1 5** (4 из фикстур), **R2 0**, **R3 53** (все в `_review`:
geant4 21, root 11, hls4ml 7, acts 6, combine 3, rucio 2, ...). Размечены все 58 кандидатов (решение владельца: метки предлагает Claude, владелец принял), `evals/g1/links_labeled.csv`,
отчёт `docs/benchmarks/links-precision.md`: **R1 1,00 (5/5), R2 n/a, R3 0,66 (35/53)**; без офлайн-фикстур R3 0,62 (29/47).
Критерий метки 1: статья о самом ПО, развивает его или использует в работе (по заголовку и аннотации); 0: имя в другом смысле
или ПО только упомянуто. Ошибки R3: 15 из 18 — омонимы имени проекта (ACTS: «acts as» 6; Combine: глагол 3; ROOT: «square root»,
«Root Mean Square» 6), ещё 3 — упоминание без использования. Geant4 20/21, hls4ml 5/7. R1 = 1,00 держится только на фикстурах.

**Открыто (решения владельца):**
- ~~DAG падает на `dq_silver`~~ **Закрыто 2026-12-15 (решение владельца):** окно `published_at_min` в `thresholds.yaml` опущено
  до `1950-01-01` (было `1990-01-01` по ТЗ; 37 настоящих статей INSPIRE 1975-1989 годов), новая база числа строк 6795
  подтверждена прогоном `manual-2026-12-15-approve-1` (`approved_by=beish accepted=1`, по runbook §1 п.3). Следующий прогон DAG:
  success, все 11 задач, DQ без нарушений; gold_trends 686, gold_impact 106 строк.
- R1 и R2 редки: в аннотациях INSPIRE ссылки на GitHub встречаются редко, записей Zenodo со ссылкой на статьи нет. Для 20+ на правило нужна
  глубина больше 30 дней (курсоры уже стоят, нужен их сброс) или срез OpenAlex (H4); либо принять меньшую выборку R1/R2.
- ~~Омонимы ACTS и Combine~~ **Закрыто 2026-12-15 (решение владельца):** в сиде проекты переименованы в `A Common Tracking Software`
  и `CMS Combine`; после прогона DAG ушли ровно 9 неверных связей, новых не появилось. Разметка сокращена до 49 текущих кандидатов:
  **R3 0,80 (35/44)**, без фикстур 0,76 (29/38); до переименования было 0,66 (35/53).
- ~~Омоним ROOT~~ **Закрыто 2026-12-15 (решение владельца):** R3 ищет имя только из заглавных букв (не меньше двух: `ROOT`,
  `CMSSW`) с учётом регистра (`name_in_text` в `platform/spark/link_rules.py`, спека part2 §1). После прогона DAG ушли ровно 6
  неверных связей ROOT, верные остались, новых нет. Разметка 43 пары: **R3 0,92 (35/38)**, без фикстур 0,91 (29/32).
  Оставшиеся 3 ошибки R3 — упоминание ПО без использования (hls4ml как имя набора данных и как аналог, поле «для GEANT4»);
  правилом по имени их не отличить. Ограничение: заголовок целиком в верхнем регистре («SQUARE ROOT») всё ещё совпадёт.
- Объём выборки: 58 пар вместо ~100, R1 5 (из фикстур), R2 0. Добрать можно после H4 (срез OpenAlex) или большей глубины INSPIRE.

## 0c. Итоги на 2026-12-15: H2 закрыта (читать первым, затем 0b, 0a и 0)

Тот же стенд (Windows). Живой сбор разовым контейнером, демон harvester (офлайн) не трогали:
`docker compose --profile core run --rm --no-deps -T harvester run --once --sources github,zenodo`. `GITHUB_TOKEN` в `.env` пуст:
для 3 репозиториев реестра (6 запросов) хватает анонимного лимита 60/ч; для ежедневного сбора по большому реестру токен нужен.

**Найдено и исправлено:** анонимный Zenodo на `size>25` отвечает 400 («Page size cannot be greater than 25»), а по спеке было 100;
первый проход упал. Теперь `ZENODO_PAGE_SIZE` по умолчанию 25 и выше 25 не поднимается (`internal/source/zenodo.go`, `cmd/harvester/main.go`),
тест `internal/source/zenodo_page_size_test.go`, спека `wave2-s4-spec-part1.md` и `docs/sources.md` обновлены. Образ harvester пересобран
(работающий демон на старом образе до пересоздания контейнера).

**Результат после правки:** проход `valid=223` (3 `RepoSnapshot`, 219 `Release`, 1 `SoftwareRecord`), `dlq.code` пуст; subjects в Schema Registry
по контракту (`raw.code.github-org.scipulse.v1.RepoSnapshot`/`.Release`, `raw.code.zenodo-value`, `dlq.code-value`). DAG `scipulse_etl` success
(11/11): `bronze_ingest` и `bronze_to_silver` 453 строки (444 GitHub за два прохода, 1 Zenodo, 8 статей), `avro_skipped=0`; DQ `silver_code`
и `silver_links` без провалов (30 проверок); `gold_impact` 105 строк, `DROP PARTITION` в gold v1 отработал (61 партиция). Сумма релизов в
`dm_hep_software_impact` совпала с ответом API до единицы: root 67, rucio 100, xrootd 52. Форма Zenodo совпала с контрактом:
`related_identifiers[]` с полями `identifier`, `relation`, `scheme`, `resource_type`.

**Найдено:**
1. **Исправлено (по решению владельца):** Zenodo отвечает 3–30 с, один раз 504 через 60 с; при таймауте клиента 45 с и повторах только на 429/503
   медленный ответ или 504 ронял весь проход `zenodo`. Теперь `getWithRetry` повторяет и 502/504, и таймаут запроса (пауза: `Retry-After`, иначе 5 с;
   всего до 5 повторов); отменённый контекст и прочие статусы не повторяются. Тесты `internal/source/zenodo_retry_test.go`.
2. **Исправлено 2026-12-15 (0g):** релизы GitHub брались только с первой страницы (`per_page=100`, допущение [А] спеки), у rucio ровно 100; теперь постранично, до 10 страниц.
3. Не ошибка: у rucio и xrootd в Zenodo нет записей со ссылкой на их GitHub (данные такие, запрос верный); у ROOT одна запись (`isDerivedFrom`).
4. **Исправлено:** запрос с курсором `AND updated:[2026-09-03T10:37:20.557340+00:00 TO *]` без кавычек ломался (`:` и `+` в дате), Zenodo находил
   5 809 698 записей вместо 1, проход дошёл до 38-й страницы и упал на HTTP 500. Теперь дата в кавычках (`updated:["<since>" TO *]`), тесты
   `internal/source/zenodo_query_test.go`. На первом проходе курсора нет, поэтому дефект проявился только на втором. Живая проверка
   после правки: проход `zenodo` за 43 с, `valid=1`. Мелочь: у rucio и xrootd в `harvest_cursors.last_error` остался текст ошибки первого
   прохода (при 0 записей строка курсора не обновляется). **Исправлено 2026-12-15 (0g):** успешный проход очищает `last_error`.
   **Последствие на стенде:** до падения в `raw.code.zenodo` попали 924 посторонние записи (оффсеты 1–924, напр. статья про желейные конфеты)
   и 1 запись в `dlq.code` (плохой DOI). Курсор root не сдвинулся. Записи пока не в bronze (DAG после этого не запускали); при следующем
   `bronze_ingest` они уйдут в bronze и `silver.software_records`. Чистить ли их (`kafka-delete-records` до оффсета 925, это разрушительно) или
   оставить как шум на dev-стенде, решает владелец. **Решено 2026-12-15 (0g):** не трогать (удаление из bronze необратимо, в витрины почти не попадают);
   если чистить, то только silver и по отдельной команде.

Следующее: H3 (разметка ~100 пар, `scripts/eval_links.py`), H4 (срез OpenAlex, двойной прогон `backfill_openalex`).

## 0b. Итоги на 2026-12-15: H1 закрыта на Windows (читать первым, затем 0a и 0)

Стенд: Windows, Docker Desktop (диск на `F:\DockerDesktopWSL`, ≈ 23,5 ГБ ОЗУ; на `C:` свободно всего 18 ГБ). **Скрипт H1: 15/15 PASS**, включая `14_etl_run`.
**DAG `scipulse_etl` прошёл целиком `success` трижды**: плановый `scheduled__2026-12-15T03:00` (исправление окна `INTERVAL_START` подтверждено вживую:
`reconcile` success) и два ручных. В `ops_pipeline_runs` по строке на каждую из 11 задач в каждом прогоне. rows_out ручного прогона после сида:
`check_sources` 3, `harvest` 8, `bronze_ingest` 8, `bronze_to_silver` 8, `enrich_projects` 6, `link_entities` 4, `dq_silver` 30, `gold_trends` 5, `gold_impact` 4,
`dq_gold` 2, `reconcile` 0 (`hours=24 pairs=0`: стек поднят с нуля около 06:30, а окно закрывается раньше, так что сравнивать нечего; панель «Reconciliation 24h» пуста по той же причине).
Grafana: 6 правил, все `health: ok` и `inactive`; на дашборде pipeline-health все 9 панелей отвечают без ошибок (проверено через `/api/ds/query`).

Что выяснилось:
1. **Сид реестра не входит в скрипт H1.** На свежем стеке реестр пуст: `enrich_projects` пишет «No active projects or repos in ClickHouse registry»,
   `link_entities`/`gold_impact` дают 0 строк, витрина `dm_hep_software_impact` пустая, горит `MartStale`. После сида (README, `reference/seed_registry.py`)
   цепочка даёт ненулевые строки и `MartStale` гаснет. **Решено 2026-12-15 (0g):** шаг `12a_seed_registry` в скрипте H1.
2. **`DqFailed` горел от warn-проверки** `papers_positive:last_closed_month` (в ноябре 2026 ноль статей: офлайн-кэш датирован 2024 годом) при успешном DAG.
   Решение владельца: алерт поднимают только проверки `severity='error'`. Правка в `rules.yml` и спеке `wave2-s3-round3-spec.md`, тесты в `tests/test_grafana_config.py`.
3. Если стек уже работает и в это время запустить скрипт H1, шаг `08_up_full` пересоздаёт контейнеры Airflow и убивает идущую задачу: лог обрывается без ошибки,
   строка в `ops_pipeline_runs` не пишется. Дальше её подхватывает retry; дефекта в коде здесь нет.
4. Мелочи: панель «Consumer lag» один раз показала −3 (вероятно, kafka-exporter читает смещения в разные моменты); на Windows тест `test_script_is_valid_bash`
   падает из-за WSL-`bash` с путём через обратные слэши; живые тесты `test_grafana_config.py` без локального `clickhouse`/`chdb` пропускаются
   (сценарий DqFailed проверен через `clickhouse local` в контейнере).

Следующее по плану из раздела 0: H2 (GitHub и Zenodo, нужен `GITHUB_TOKEN`), H3, H4.

## 0a. Итоги на 2026-12-14: H1 на Ubuntu (читать первым, затем раздел 0)

Стенд: Ubuntu, Docker без Docker Desktop, 64 ГБ ОЗУ. Шаги 01–09, 11–13 скрипта H1 зелёные (образы, стек `core`+`full`, импорт DAG, Prometheus, 6 правил Grafana).
**DAG `scipulse_etl` впервые прошёл почти целиком:** в прогоне `scheduled__2026-12-14T03:00:00+00:00` все задачи `success`
(`harvest`, `bronze_ingest`, `bronze_to_silver`, `enrich_projects`, `link_entities`, `dq_silver` 30 проверок/0 ошибок, `gold_trends`, `gold_impact`, `dq_gold` rows_out=2), **кроме `reconcile`**.
Подсчёт строк `ops_pipeline_runs` и rows_out всех Spark-задач ещё не сделан.

Найдено и исправлено (в рабочем дереве, **не закоммичено**, ждёт команды владельца «коммить и пушь»):
1. **Гонка в `scripts/h1_live_check.sh`.** После `up --wait` DAG ещё нет в базе: `dags unpause` отвечает «No paused DAGs were found» с кодом 0,
   DAG создаётся на паузе, прогон висит в `queued` все 40 минут (шаги 10 и 14 FAIL). Теперь скрипт ждёт до 5 минут появления 4 DAG и перед `trigger` проверяет `is_paused False`.
2. **`airflow-api-server` у лимита памяти (768m):** ~690 МБ анонимной памяти, кэш файлов выдавлен, Execution API отвечал задачам 10–24 с,
   клиент Task SDK исчерпал повторы, задача (`dq_silver`) упала с пустым логом и ошибкой «not found in serialized_dag table» в планировщике.
   `mem_limit` поднят до 1536m (бюджет `full` ≈ 14,05 ГБ из 15). На работающем контейнере уже применено `docker update --memory 1536m`.
3. В `docker-compose.yml` в рабочем дереве была случайная правка (отступ перед `name: scipulse`), из-за неё `docker compose` не читал файл; убрана по согласию владельца.
Тесты: `tests/test_h1_live_findings.py` (4 теста, статические, без Docker); запуск `uvx --with pyyaml pytest tests/test_h1_live_findings.py -q` (pytest в системном python нет).

**Найдено, НЕ исправлено (следующий шаг):** `reconcile` в плановом прогоне падает: `--window "2026-12-14T03:00:00+00:00..2026-12-14T03:00:00+00:00"`,
«--window end must be after start». В Airflow 3 cron-расписание по умолчанию даёт `data_interval_start == data_interval_end` (CronTriggerTimetable),
а `INTERVAL_START` в `platform/airflow/dags/scipulse_etl.py` подставляет `run_after - 1 день` только когда интервал не определён.
Вариант правки: начало окна = конец − 1 день, если `data_interval_start` пуст или не меньше конца; добавить тест в `tests/test_dags.py`. В ручном прогоне `reconcile` проходил.

Прочее: «Error in callback at index 0: str» в планировщике, когда исполнитель сам помечает задачу failed (колбэк Airflow тогда не вызывается, строка в `ops_pipeline_runs` может не записаться);
в Spark-логах безвредное `load-spark-env.sh: ps: command not found`. На момент записки в очереди стоит ручной прогон `manual__2026-12-14T11:34:24...` (max_active_runs=1).

## 0. Итоги на 2026-12-12

**Код Волны 2 написан и запушен** (ветка `claude/upbeat-goodall-bw07ld`, на момент записки последний коммит `5c87aa5`, PR не создавался):
S3 (минимум): C2, C3, C7, M3, M6, P2 (Airflow), P4 (Grafana: 6 алертов из 10, один дашборд pipeline-health из 4);
S4: C4, C5, P5, P6, P7. Спеки: `docs/plans/wave2-s3-round3-spec.md`, `wave2-s4-spec-part1..3.md`; индекс и карточки: `SPRINT.md`, `sprint/`.
Роли агентов — по `lean-coder` (репозиторий `Su3r3n/lean-coder`), но с моделями из этой записки: тестер и ревьюер на opus или sonnet, кодеры haiku/sonnet.

**Живая проверка H1** на домашнем ПК (Windows, Docker Desktop, диск Docker на `F:\DockerDesktopWSL`, лимит памяти ≈ 23,5 ГБ),
запуск: `& "C:\Program Files\Git\bin\bash.exe" -c "bash scripts/h1_live_check.sh 2>&1 | tee h1.log"`. Результат:
- работает: сборка образов `scipulse/spark`, `scipulse/airflow:3.0.6`, `scipulse/grafana:11.3.0` (плагин ClickHouse 4.14.0), `scipulse/debezium-connect` (JMX-агент);
  весь стек `core`+`full` поднимается и `healthy`; ошибок импорта DAG нет; в Grafana 6 правил; запись `ops_pipeline_runs` из Airflow работает.
- **не закончено:** прогон DAG `scipulse_etl` до `success`. Последний шаг: `harvest` теперь вызывается как `harvester run --once ...`
  (коммит `5c87aa5`), результат повторного запуска ещё не смотрели. Spark-задачи (`bronze_ingest`, `bronze_to_silver`, `enrich_projects`,
  `link_entities`, `dq_silver`, `gold_trends`, `gold_impact`, `dq_gold`, `reconcile`) в Airflow ещё ни разу не запускались.

Ошибки, найденные живьём (все исправлены; в песочнице не видны, потому что образы там не собираются): профиль `core` при сборке `spark`
(`Makefile`, скрипт H1); права папки `/kafka/jmx` (`ADD --chmod` задаёт права и каталогу); версия плагина Grafana (4.14.1 на grafana.com нет, 4.14.0 есть);
окно healthcheck Grafana (миграции 3 минуты на медленном диске); `data_interval_*` и `ts_nodash` не определены при ручном запуске в Airflow 3
(теперь `dag_run.run_after`); ClickHouse отвечает 403, если логин передан и в `Authorization`, и в `X-ClickHouse-User`; шаг `harvest` вызывал
несуществующую подкоманду; `airflow dags list-runs` принимает dag_id позиционно; `python3` в Git Bash нет. Урок: каждый вызов одной части другой
(CLI harvester, аргументы Spark-джоб и `dq_run.py`, переменные окружения контейнеров) стоит сверять с реальным контрактом до живого запуска.

**Ловушки Docker Desktop (на ПК с мало места на `C:`):** диск `docker_data.vhdx` и маленький `main\ext4.vhdx` (в нём база образов) должны жить на одном диске
с запасом; перенос через настройки не применится, если на `C:` нет места; после неудачных переносов Docker стартует пустым, образы пересобираются
(40–60 минут). Не удалять `F:\DockerDesktopWSL` без нужды.

**Что делать дальше (по порядку):**
1. `git pull`, затем `docker compose --profile core --profile full exec -T airflow-scheduler airflow dags trigger scipulse_etl`.
2. Состояние: `airflow dags list-runs scipulse_etl` (dag_id позиционно), `airflow tasks states-for-dag-run scipulse_etl <run_id>`,
   `SELECT task_id, status, rows_out FROM scipulse.ops_pipeline_runs ORDER BY started_at` через `clickhouse-client`.
3. Для первой `failed` задачи прочитать лог: `/opt/airflow/logs/dag_id=scipulse_etl/run_id=<run_id>/task_id=<задача>/attempt=N.log` (внутри `airflow-scheduler`).
   Файлы DAG и `platform/etl` смонтированы в контейнеры: после `git pull` пересборка не нужна.
4. Когда DAG станет `success`: H2 (настоящие ответы GitHub и Zenodo, `GITHUB_TOKEN` в `.env`), H3 (разметка ~100 пар, `scripts/eval_links.py`),
   H4 (срез OpenAlex на один месяц, двойной прогон `backfill_openalex`). Затем хвосты Волны 2 и приёмка; PR и слияние только по команде владельца.
5. Волна 3 (S5 нагрузка и chaos, S6 релиз, `scipulse_part1_agents_plan.md`) начинается только после зелёного `make nuke && make up-full`.

**Слой интеграционных проверок в песочнице** (коммиты `456bb71`, `cbc44f7`, `3531eb8`; `tests/integration/`, запуск только при `INTEGRATION=1`, без него все тесты
пропускаются): этап 1 ClickHouse (63 теста), этап 2 harvester против Kafka, Schema Registry и Postgres (12), этап 3 Spark-шаги DAG на Kafka, Iceberg (MinIO) и ClickHouse
(14 тестов, ≈ 14 минут, нужны `SPARK_IT_PYTHON` и jar-файлы с Maven). Контейнеры поднимаются из `docker-compose.yml` (профиль core: `docker compose --profile core up -d --wait
clickhouse postgres kafka schema-registry minio`, затем `up pg-init kafka-init registry-init minio-init ch-init`); Docker в песочнице надо запускать вручную
(`dockerd`), Docker Hub иногда отвечает 429. Настоящих дефектов в логике Spark-задач эти проверки не нашли: вероятные проблемы Airflow-прогона лежат в обвязке
(контейнеры, образы, окружение). Закрыто мелочами: `rows_out` теперь печатают `harvest` (число валидных записей), `bronze_ingest` и `enrich_projects`; в
`reference/topics_map.csv` добавлены `Experiment-HEP`, `Computing`, `Distributed Grid Computing`; ловушка checkpoint bronze описана в `docs/runbook.md`.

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
| m8 | закрыто раньше (P5), подтверждено в S6: `avro_router.decode_records` декодирует writer-схемой по schema id из Schema Registry | `platform/spark/avro_router.py` |
| MERGE `OR` | закрыто раньше, подтверждено в S6: `attach_silver_keys` (min ключ по paper_key, doi, arxiv_id) и `MERGE ON paper_key` без `OR`. S6-B: окно по `arxiv_clean` в `resolve_paper_keys` заменено агрегатом и join (OOM на 100k строк) | `platform/spark/paper_merge.py` |
| L6 | закрыто раньше: образ Grafana собирается со встроенным плагином | `platform/grafana/Dockerfile` |
| CONSTRAINTS | закрыто в S6: профиль `grafana_ro_profile` (`readonly=2`, `max_execution_time` 1–60, `max_memory_usage` от 100 МБ до 1 ГБ), на стенде нарушения дают код 452; `queryTimeout: 50` у источника Grafana (плагин добавляет 3–4 с) | `platform/clickhouse/00_users.sql`, `datasources.yml` |
| MinIO | решено в S6: ADR-009, в v1.0 остаётся закреплённый `bitnamilegacy/minio`, замена — в части 2 | `docs/adr/ADR-009-object-storage-minio.md` |
| S3-M1 | закрыто в S6: `kgo.KeepControlRecords()` + `ReadCommitted`; маркер транзакции двигает позицию, тест на kfake с commit-маркером и abort | `internal/registry/reader.go` |
| S3-M2 | закрыто 2026-12-15: `--repair` читает bronze из одного закреплённого снапшота Iceberg (`_pinned_bronze`, `VERSION AS OF`) | `reconcile.py` |
| S3-M3 | закрыто раньше, подтверждено в S6: при падении числа строк `accept_refused=row_count_decreased` | `dq_run.py` |
| S3-M6/M7 | закрыто: `check_repair_allowed` вызывается первой строкой `_repair`; пул pgx harvester с `HARVESTER_DB_MAX_CONNS` (4) — S6 | `reconcile.py`, `cmd/harvester/main.go` |
| C2-I1 | закрыто 2026-12-15: `replay-dlq` падает с «no progress», если 60 с (`Config.IdleTimeout`) не приходит ни одной записи | `internal/replay/replay.go` |
| C2-I2 | закрыто в S6: `--reason` проверяется по списку правил (код 2); идемпотентность и at-least-once записаны в runbook | `cmd/harvester/main.go`, `docs/runbook.md` |
| P2-I1 | закрыто в S6: без дублей `check_sources` (skipped); `GITHUB_TOKEN`, `HARVESTER_DB_DSN`, `MINIO_ROOT_PASSWORD`, `CLICKHOUSE_SPARK_PASSWORD` только у `airflow-scheduler`; Fernet и JWT из `.env` (`:?`), ключ стенда ротирован, проверка `scripts/check_env.py` | `platform/airflow`, `docker-compose.yml` |
| Тесты Spark в песочнице | нужны `ICEBERG_JAR`, `PYSPARK_PYTHON` и `PYSPARK_DRIVER_PYTHON` на python из venv, иначе `PYTHON_VERSION_MISMATCH` | среда |
| Отложено в минимуме | закрыто 2026-12-15 (HANDOFF 0f): все 10 алертов ТЗ §9.2 и 4 дашборда ТЗ §9.3 (Benchmark — S5-3) | `platform/grafana` |
| P6-I1 | закрыто в S6: `(?U)` в `whole_word`, тест сравнивает с `keyword_in_text` на Zürich, München, кириллице | `platform/spark/link_rules.py` |
| P6-I2 | проверено на стенде в S6: `link_entities` в прогоне `scipulse_etl` — success | `platform/spark/link_entities.py` |
| S4-live | проверено в H2 (HANDOFF 0c): GitHub и Zenodo API, Schema Registry, `bronze_to_silver` по новым топикам, `DROP PARTITION` в gold v1. Не проверено: `groupBitXor(cityHash64(...))`; релизы GitHub только с первой страницы | стенд владельца (H3) |
| P7-I1 | закрыто 2026-12-15: пустой `--snapshot-path`, `.` или путь, равный самому `BACKFILL_ROOT`, дают код 2 | `platform/spark/backfill_openalex.py` |
| P7-I2 | закрыто в S6: записано в runbook (раздел про счётчики `backfill_openalex`) | `docs/runbook.md` |
| P7-live | проверено в H4 (HANDOFF 0e): настоящий снапшот (`data/jsonl/works/`), фильтр `topics.id:T10048`, двойной прогон: `written=0`, суммы silver и `dm_research_trends` равны, `approved_by` работает. Найден и исправлен месяц до 1970 в витринах | — |
| Допущения | закрыто 2026-12-15 (0g): порог роста числа строк 50% и lookback 24 ч подтверждены владельцем | `thresholds.yaml` |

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

- 2026-12-17, CI: после 12a786c зелёные go (4), python, dags; spark и contracts падали на Docker Hub (401 из-за учётных данных раннера, затем 429). Добавлен `DOCKER_CONFIG` с пустым конфигом (анонимное скачивание); прогон после этого коммита ещё не проверен. Дальше: проверить CI, временная ветка для красного CI, финальное ревью, чистый стенд и PR/тег по команде владельца.
