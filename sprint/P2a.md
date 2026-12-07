TASK: P2a — steps.sh, maintenance.py, rows_out
TYPE: code
GOAL: единая точка запуска шагов ETL и обслуживание Iceberg.
CONTEXT: docs/plans/wave2-s3-round3-spec.md, раздел 1 «P2» (файлы steps.sh, maintenance.py) и раздел 2 «steps.sh», «maintenance.py». Решение владельца: параметры обслуживания по §8.5 (expire 7 дней, retain_last 20, orphans 3 дня, rewrite 128 МБ).
FILES: platform/etl/steps.sh, platform/spark/maintenance.py, platform/spark/{bronze_to_silver,silver_to_gold_impact,reconcile}.py и gold-trends джоба (только печать rows_out=N), platform/dq/dq_run.py (печать rows_out)
INTERFACES: bash /opt/etl/steps.sh <step> [args]; шаги и правила — в спеке; последняя строка stdout rows_out=<int>; неизвестный шаг → код 2; link_entities без файла → «skip…» и rows_out=0; backfill_openalex → код 1 «not implemented (P7, S4-6)»; replay_dlq вызывает harvester replay-dlq.
IMPLEMENTATION NOTES: set -euo pipefail; PYTHONPATH включает JOBS_DIR для dq_run.py. Теги снапшотов не трогать.
TEST CASES: раздел 4 спеки, «steps.sh».
DOD:
- [ ] bash -n steps.sh проходит
- [ ] все тесты проходят
CHECK: bash -n platform/etl/steps.sh && python -m pytest platform/spark -q && python -m pytest tests -q
TESTS FIRST: yes
REVIEW: optional
DEPENDS ON: M6
