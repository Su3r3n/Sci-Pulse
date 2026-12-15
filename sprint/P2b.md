TASK: P2b — DAG и scipulse_lib
TYPE: code
GOAL: DAG scipulse_etl (11 задач), iceberg_maintenance, backfill_openalex, dlq_replay и вспомогательные функции.
CONTEXT: docs/plans/wave2-s3-round3-spec.md, раздел 2 «DAG scipulse_etl», «Остальные DAG», «scipulse_lib». Граф подтверждён владельцем: check_sources >> harvest >> bronze_ingest >> bronze_to_silver >> enrich_projects >> link_entities >> dq_silver >> [gold_trends, gold_impact] >> dq_gold; bronze_ingest >> reconcile.
FILES: platform/airflow/dags/*.py, platform/airflow/dags/.airflowignore, platform/airflow/dags/scipulse_lib/{callbacks,check_sources}.py
INTERFACES: таблица задач (таймауты, ретраи, пул spark) из спеки; parse_rows_out, build_run_row (ровно 8 ключей), insert_rows (ошибки не пробрасывает), check_sources(candidates, probe, kafka_ok, sr_ok). Параметры DAG в bash только через env= с append_env=True.
IMPLEMENTATION NOTES: dq_silver retries=0. Airflow ставится в venv (apache-airflow==3.0.6 с constraints); если нельзя — тесты импорта пропускаются, проверка на стенде.
TEST CASES: раздел 4 спеки: «callbacks и check_sources», «Импорт DAG».
DOD:
- [ ] python -m py_compile по DAG
- [ ] тесты scipulse_lib проходят
CHECK: python -m compileall -q platform/airflow/dags && python -m pytest tests -q
TESTS FIRST: yes
REVIEW: required
DEPENDS ON: P2a

## Отчёт junior, попытка 1
STATUS: done
RESULT: DAG scipulse_etl (11 задач, граф владельца), iceberg_maintenance, backfill_openalex, dlq_replay и scipulse_lib (callbacks, check_sources) готовы. CHECK: compileall 0; test_scipulse_lib и test_dags (venv-airflow 3.0.6) 44 passed.
FILES: platform/airflow/dags/{scipulse_etl,iceberg_maintenance,backfill_openalex,dlq_replay}.py, dags/.airflowignore, dags/scipulse_lib/{__init__,callbacks,check_sources}.py
ISSUES: __init__.py добавлен (вне списка FILES). check_sources принимает kafka_ok/sr_ok как bool (в DAG их считает TCP-проверка). dlq_replay упадёт, пока нет harvester replay-dlq (C2). Коммит не делал по правилам владельца.
