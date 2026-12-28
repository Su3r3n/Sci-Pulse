# Спринт: Волна 2, S3 раунд 2 (INSPIRE, replay-dlq, JMX, M3, M6, Airflow, Grafana)
ТЗ: docs/plans/wave2-plan.md#1-задачи ; детали: docs/plans/wave2-s3-round3-spec.md
План: проверен (архитектор opus, спека утверждена владельцем: «все по рекомендациям»; ревью плана средней ролью не делалось)
Ветка: claude/upbeat-goodall-bw07ld (правила git проекта: коммит и пуш только по явной команде владельца)
Полная проверка: на стенде владельца (Ubuntu): docker build airflow и grafana, make nuke && make up-full, ручной запуск DAG scipulse_etl
Полная проверка пройдена 2026-12-15 на Windows-стенде владельца (Docker Desktop): см. HANDOFF 0h.

- [x] C3. Источник INSPIRE | тип: code | риск: обычный | ревью: optional | зависит: нет | исп.: coder-1 | 2026-12-15: отдельное ревью (optional) не проводилось; проверен живьём в H3: проход за 30 дней valid=1201, найден и исправлен OOM (страница 25)
- [x] C2. harvester replay-dlq | тип: code | риск: обычный | ревью: required | зависит: C3 | исп.: coder-1
- [x] C7. JMX-агент Debezium | тип: code | риск: обычный | ревью: optional | зависит: нет | исп.: coder-1 | 2026-12-15: агент был в образе и отдавал метрику; добавлен алерт CdcDisconnected (7-е правило), проверен живьём
- [x] M3. accept-row-count только рост | тип: code | риск: данные | ревью: required | зависит: нет | исп.: coder-2
- [x] M6. check_repair_allowed в _repair | тип: code | риск: данные | ревью: required | зависит: M3 | исп.: coder-2
- [x] P2a. steps.sh, maintenance.py, rows_out | тип: code | риск: обычный | ревью: optional | зависит: M6 | исп.: coder-2
- [x] P2b. DAG и scipulse_lib | тип: code | риск: обычный | ревью: required | зависит: P2a | исп.: coder-2
- [x] P2c. Образ Airflow, compose, Makefile | тип: code | риск: обычный | ревью: optional | зависит: P2b | исп.: coder-2
- [x] P4a. Представления CH, гранты, job connect | тип: code | риск: обычный | ревью: optional | зависит: нет | исп.: coder-2
- [x] P4b. Образ Grafana и блок compose | тип: code | риск: обычный | ревью: optional | зависит: P2c | исп.: coder-2
- [x] P4c. Правила алертов (минимум: 6 из 10) | тип: code | риск: обычный | ревью: optional | зависит: P4a | исп.: coder-2 | 2026-12-15: добавлены остальные 4 (CdcDisconnected, SourceStale, NoNewPapers, EtlRunFailed), 10 из 10
- [x] P4d. Дашборд pipeline-health (минимум: 1 из 4) | тип: code | риск: обычный | ревью: optional | зависит: P4a | исп.: coder-2 | 2026-12-15: добавлены research-trends, hep-software-impact, live-activity, 4 из 4
- [x] H1. Живая проверка на стенде | тип: human | зависит: P2c, P4d | 2026-12-15: скрипт H1 15/15 PASS, DAG scipulse_etl success (Windows-стенд владельца, HANDOFF 0b)

Минимум раунда (решение владельца): C2 круг 2, P2b, P2c, P4a, P4b, P4c (HarvesterDown, ConsumerLagHigh, DlqRateHigh, MartStale, DqFailed, ReconMismatch), P4d только pipeline-health, затем H1. Остальные 4 алерта и 3 дашборда откладываются.

S4 срез 1 (без Docker): спека docs/plans/wave2-s4-spec-part1.md
- [x] K1. C4 GitHub + C5 Zenodo + обобщение sink (Go) | ревью: accept с замечаниями, ETag после Put исправлен | исп.: coder-1
- [x] K2. P5 avro_router, code_silver, DQ silver_code (Spark) | ревью: accept с замечаниями, порог пропущенных кадров добавлен | исп.: coder-2
- [x] H2. Живая проверка S4 на стенде: запись настоящих ответов GitHub и Zenodo, прогон bronze_to_silver по новым топикам | 2026-12-15: DAG success, найден и исправлен предел size=25 у Zenodo (HANDOFF 0c)

S4 срез 2: спека docs/plans/wave2-s4-spec-part2.md
- [x] P6-K1. Связывание R1–R3 (link_rules, link_entities, DQ silver_links) | ревью: accept с замечаниями | исп.: coder-2
- [x] P6-K2. Gold v1 (impact, trends), защита DROP PARTITION | ревью: return, исправлено в круге 2 | исп.: coder-2
- [x] P6-T. Тесты, scripts/eval_links.py, шаблон docs/benchmarks/links-precision.md | исп.: tester
- [x] H3. Разметка ~100 пар (evals/g1/links_labeled.csv), затем scripts/eval_links.py -> precision по правилам | 2026-12-15: принято владельцем как итог Волны 2 с ограничением: 48 пар вместо ~100, R1 только фикстуры (5/5), R2 кандидатов нет, R3 0.91 (39/43); добор R1/R2 в Волне 3, если появится источник со ссылками на код

S4 срез 3: спека docs/plans/wave2-s4-spec-part3.md
- [x] P7-K1. backfill_openalex.py, prepare_paper_updates | ревью: accept с замечаниями | исп.: coder-2
- [x] P7-K2. DAG backfill_openalex, steps.sh, том data/backfill | ревью: accept | исп.: coder-2
- [x] P7-T. Фикстуры tests/fixtures/backfill, тесты | исп.: tester
- [x] H4. Скачать срез снапшота OpenAlex (один месяц, hep-ex), двойной прогон backfill_openalex, сверка контрольной суммы на стенде | 2026-12-15: срез 2 файла партиции 2026-10-14, 3740 работ T10048, повтор written=0, суммы silver и trends равны; найден и исправлен месяц до 1970 в витринах (HANDOFF 0e)

## Волна 3, S5: нагрузка, chaos, тюнинг (план: docs/plans/wave3-s5-plan.md, утверждён 2026-12-16)

- [x] S5-1a. Генератор loadgen (пейсер, steady/burst, Avro synthetic_event.v1, loadgen_sent_total) | исп.: coder-1 (sonnet), ревью: оркестратор
- [x] S5-1b. synthetic_queue (группа ch_synthetic по ТЗ §2.3) -> bench_events, дашборд Benchmark | исп.: coder-2 (sonnet)
- [x] S5-2. Методика docs/benchmarks/methodology.md | исп.: tester (sonnet)
- [x] S5-3. scripts/bench.py, замер 1k–25k соб/с: насыщения нет, 25k устойчиво, p95 <= 0,9 с; изоляция синтетики OK; время bronze_to_silver; Р-9 (ConsumerLagHigh без ch_synthetic) | исп.: tester, прогон: оркестратор
- [x] S5-4. scripts/chaos.py, C1–C5 PASS (C3 и C5 со второго прогона; находки: потеря блока Kafka engine при остановке CH, OOM harvester на INSPIRE — исправлен) | исп.: tester, прогон: оркестратор
- [x] S5-5. kafka_num_consumers 1 -> 3: задержка выше вдвое, оставлено 1
- [x] S5-6. runbook (нагрузка и chaos), HANDOFF 0i

## Волна 3, S6: хвосты, CI, GH Archive, релиз v1.0 (план: docs/plans/wave3-s6-plan.md, утверждён 2026-12-16)

- [x] S6-T1. Хвосты Go: S3-M1 (CatchUp с маркером транзакции, KeepControlRecords + ReadCommitted), S3-M7 (HARVESTER_DB_MAX_CONNS), C2-I2 (проверка --reason) | исп.: coder-1 (sonnet)
- [x] S6-C6. Источник gharchive: поток json.gz, фильтр по репозиториям реестра, курсор по часам, кеш с ротацией; живьём 23 ч за 45 с, пик ~15 МиБ, события в live_code_1m | исп.: coder-1, прогон: оркестратор
- [x] S6-T2. Хвосты Spark/CH/Airflow: P6-I1 (?U), CONSTRAINTS для grafana_ro (проверено на стенде, queryTimeout 50), P2-I1 (секреты только у scheduler, Fernet ротирован, scripts/check_env.py); m8, MERGE OR, S3-M3, S3-M6 были закрыты раньше | исп.: coder-2 (sonnet)
- [x] S6-K. Потеря блока Kafka engine в C3: 10 прогонов (stop ×5, kill ×5) без потерь, ADR-010 (известное ограничение) | оркестратор
- [x] S6-B. bronze_to_silver на 10k/100k/630k: найдены и исправлены OOM (окно по NULL arXiv, 2 партиции на батч, cache в куче); 74 / 823 / 4538 с | оркестратор
- [x] S6-4. CI .github/workflows/ci.yml (go -race, pytest, spark, contracts FULL, dags, e2e по dispatch) | исп.: tester; прогон на GitHub — после пуша
- [x] S6-D. docs/contracts.md, runbook, ADR-008/009/010, README (EN), отчёт docs/report.md
- [x] S6-R. Релиз v1.0: чистый стенд пройден (H1 16/16, e2e, бенч), красный CI на контракте проверен, PR #7 слит (`8a29267`), тег и релиз `v1.0` опубликованы, README исправлен в PR #8 (`f20aea2`) | оркестратор
- [x] S6-R2. Финальное ревью всего репозитория по критериям приёмки Части 1: `docs/reviews/v1.0-final-review.md`, блокеров нет | оркестратор
- [x] S6-R3. Правки первой группы ревью: В1, В2, С1, С2, С6, С7 | оркестратор
- [x] S6-R4. В3 и В4: SQL реестра на Postgres в CI, первый запуск e2e на GitHub с проверкой CDC (run 51966150789, зелёный) | оркестратор
- [ ] S6-R5. Остальные замечания ревью: В5, С3, С4, С5 и мелочи

