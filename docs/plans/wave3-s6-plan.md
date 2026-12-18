# План S6 (Волна 3): хвосты, CI, GH Archive, релиз v1.0

> **Статус: утверждён владельцем 2026-12-16 («утверждаю», по рекомендациям раздела 5):** GH Archive 24 ч; S6-B в отдельном каталоге, после замера удаляются только его таблицы; MinIO остаётся, с ADR; две строки секретов Airflow в `.env`; e2e вручную, если не влезет в раннер; временная ветка для красного CI.
> Основа:
> - ТЗ §3 (`docs/contracts.md`), §8.6, §10.1 (S6-1…S6-7), §10.10 (что режется в S6), §11.1 (что идёт в CI), §11.2;
> - HANDOFF разделы 0i и 2;
> - `scipulse_part1_agents_plan.md` (Волна 3).
>
> Стенд: Windows + Docker Desktop, на F: свободно 137 ГБ.

**Что уже есть.**
- S5 закрыт (`2d07444`).
- L6 закрыт: образ Grafana собирается вместе с плагином.
- Р-5 и Р-6 оформлены в ADR-002 и ADR-004.
- В `main` не влит только коммит S5.
- Нет `.github/workflows`, `docs/contracts.md`, источника `gharchive` (сейчас `unsupported source`) и ADR на Р-9.

## 1. Задачи

| ID | Кто | Цель и файлы | Готово, когда |
|---|---|---|---|
| S6-T1 | coder-1 | Хвосты Go: **S3-M1** (`CatchUp` считает дочитанным по high watermark, а не по последней записи с данными); **S3-M7** (`MaxConns` у основного пула pgx); **C2-I2** (`--reason` проверяется по списку правил replay). Файлы: `services/harvester-go/internal/registry/**`, `internal/state/**`, `internal/replay/**`, `cmd/harvester/main.go` | Юнит-тесты на хвостовой tombstone, на лимит пула и на неизвестный `--reason` (код 2) |
| S6-C6 | coder-1, после T1 | Источник **GH Archive** (§5, C6): часовые `json.gz`. Файл читается потоком (под `mem_limit 128m`) и фильтруется по `project_repos`. Курсор — последний обработанный час. Кэш на диск, повтор `--speed 60`. Выход: `code_event.v1` → `raw.code.events`. Файлы: `internal/source/gharchive*.go`, `main.go` (`buildSources`), `docs/sources.md` | Фикстура на 2–3 часа; офлайн-прогон доходит до `live_code_1m` и `silver.code_events`; пик памяти < 100 МБ |
| S6-T2 | coder-2 | Хвосты Spark, ClickHouse, Airflow: **MERGE `OR`** (ключ цели вычисляется заранее, `MERGE ON paper_id`); **m8** (защита: id схемы в сообщении сверяется с зарегистрированным `paper.v1`, чужой id уходит в счётчик ошибок); **S3-M3** (`--accept-row-count` принимает только рост); **S3-M6** (`check_repair_allowed` в основном пути `--repair`); **P6-I1** (`(?U)` в `whole_word`); **CONSTRAINTS** (профиль `grafana_ro`); **P2-I1** (без дублей `check_sources:<src>`; секреты только у scheduler). Файлы: `platform/spark/**`, `platform/airflow/**`, `platform/clickhouse/00_users.sql`, `docker-compose.yml` (env Airflow) | Тесты на повторный `MERGE` с дублями в silver, на падение числа строк, на не-ASCII в R3; ClickHouse отклоняет запрос `grafana_ro` с `max_execution_time=0` |
| S6-K | оркестратор | **Потеря блока Kafka engine (C3):** 5 прогонов `chaos.py --only C3` со `stop` и 5 с `kill`. Смотрим `system.kafka_consumers`, лог ClickHouse и смещения группы `ch_synthetic`. Пробуем `kafka_commit_every_batch` и `kafka_max_block_size`. Ограничение по времени: 3 ч | Причина найдена и исправлена (C3 ×5 без потерь), либо оформлено ADR «известное ограничение» с доказательством, что сверка ловит потерю для настоящих данных (`live_papers_1m`) |
| S6-B | оркестратор | **`bronze_to_silver` на большом объёме:** 10k, 100k и 630k работ из среза `data/backfill/openalex-2026-10-14`. Прогоны идут в отдельном каталоге Iceberg: своя база Postgres `iceberg_bench` (`ICEBERG_DB`) и `ICEBERG_WAREHOUSE=s3a://warehouse/bench/`; рабочее silver не трогается, код джоб не меняется. P6-I2: `link_entities` целиком на стенде | Три точки времени и памяти в `docs/benchmarks/bench.md` |
| S6-4 | tester | **CI** `.github/workflows/ci.yml` по §11.1:<br>- `gofmt`, `vet`, `go test -race` для 4 модулей и 41 пробы;<br>- `pytest`, без живых тестов;<br>- совместимость `contracts/*.avsc` через Schema Registry в `services`;<br>- импорт DAG;<br>- e2e на урезанном compose (Kafka, SR, Postgres, Debezium, MinIO, ClickHouse, Spark; `make e2e`);<br>- изоляция синтетики | Зелёный прогон на GitHub в этой ветке; удаление обязательного поля из схемы красит CI (проверяется во временной ветке, которая потом удаляется) |
| S6-D | tester | **Документы:** `docs/contracts.md` (поля всех 7 схем); runbook (C2-I2, P7-I2, итоги C3); ADR на Р-9 и на MinIO; финальный README EN и RU; отчёт `docs/report.md` до 2 страниц (§10.10). Ноутбук S4-8 — только если останется время | Владелец принял тексты |
| S6-R | оркестратор и критик | Финальное ревью всего репозитория по критериям приёмки Части 1. **Проверка на чистой машине** (`make nuke && make up-full`, H1, `make e2e`, короткий `make bench`; не режется). PR в `main`, тег `v1.0` | Всё зелёное; nuke, PR, слияние и тег — только по командам владельца |

## 2. Контракты

- `code_event.v1` и `raw.code.events` (ключ `event_id`) уже существуют, так же как `code_events_queue` → `live_code_1m`. GH Archive их не меняет.
- `event_id` — id события GH Archive. Дубли при повторе часа снимает `MERGE` по `event_id` в silver.
- Курсор GH Archive: `harvest_cursors(source='gharchive', scope='global', cursor_value='YYYY-MM-DD-HH')` (с ведущим нулём, чтобы строки сравнивались как время; имя файла GH Archive и `source_hour` в событии — `YYYY-MM-DD-H`), правило курсора из §5: курсор двигается только после подтверждения Kafka.
- Env GH Archive:
  - `GHARCHIVE_BASE_URL` (`https://data.gharchive.org`);
  - `GHARCHIVE_INITIAL_LOOKBACK` (24 ч);
  - `GHARCHIVE_MAX_HOURS_PER_PASS` (6).
- Спарк-джобы новых CLI-флагов и env не получают: S6-B переключает каталог через существующие `ICEBERG_DB` и `ICEBERG_WAREHOUSE`.

## 3. Порядок

1. Параллельно: T1 (coder-1), T2 (coder-2), S6-4 и S6-D-контракты (tester), S6-K (оркестратор на стенде).
2. Затем S6-C6 (coder-1) и S6-B (оркестратор). CI получает job GH Archive после слияния C6.
3. Критик смотрит дифф. Тестер прогоняет всё заново, максимум 3 круга.
4. Коммит по правилу «тесты зелёные — коммитить».
5. S6-D README и отчёт, затем S6-R.

## 4. Тесты

**Юнит:**
- tombstone в `CatchUp`;
- лимит пула;
- `--reason`;
- повторный `MERGE` с дублями;
- `--accept-row-count` при падении числа строк;
- Unicode в R3;
- разбор GH Archive: битая строка уходит в DLQ, чужой репозиторий отфильтровывается;
- курсор не двигается при ошибке Kafka.

**Граничные случаи:**
- пустой час GH Archive;
- час ещё не опубликован (404): это не ошибка, проход ждёт;
- часовой файл больше 100 МБ: потоковое чтение, проверка памяти.

**CI:**
- красный прогон на сломанной схеме;
- зелёный на nullable-поле с default (§10.3, S3-1).

**Стенд:**
- C3 ×10;
- H1 на чистом стеке;
- `live_code_1m` непустая после GH Archive.

## 5. Риски и вопросы владельцу

1. **GH Archive: сколько часов качать?** Один час весит примерно 50–150 МБ в `gz`.
   - Рекомендация: 24 часа для приёмки (2–4 ГБ на F:), в CI — только фикстура.
   - По §10.10 C6 режется первым.
2. **S6-B: отдельное пространство `bench_*` в Iceberg** (630k работ, после замера удаляется).
   - Удаляем только эти тестовые таблицы; рабочие bronze и silver не трогаем.
   - Согласны?
3. **MinIO.** Рекомендация: в v1.0 оставить закреплённый `bitnamilegacy/minio` и записать ADR; переход на другое S3-хранилище — в части 2.
   - Причина: менять хранилище озера перед релизом рискованно.
4. **P2-I1: секреты Airflow.** Нужны новые строки в `.env` и `.env.example`: `AIRFLOW_FERNET_KEY`, `AIRFLOW_JWT_SECRET`.
   - Генерирую их локально, в коммит попадает только `.env.example` с заглушками.
   - Можно добавить эти две строки в `.env`?
5. **CI на GitHub.**
   - Нужны раннеры (бесплатные для публичного репозитория). e2e на урезанном compose может не уложиться в 7 ГБ приватного раннера; если так, e2e запускаем вручную (`workflow_dispatch`).
   - Временная ветка для проверки «красного» CI: можно ли её запушить и потом удалить?
6. **Видео (§10.10)** записывает владелец. Сценарий на одну минуту подготовлю в `docs/report.md`.
7. **Ноутбук S4-8:** только если останется время, иначе часть 2.
