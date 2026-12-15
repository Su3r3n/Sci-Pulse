TASK: P4a — представления CH, гранты, job connect
TYPE: code
GOAL: три представления для алертов и дашборда и job connect в Prometheus.
CONTEXT: docs/plans/wave2-s3-round3-spec.md, раздел 2 «ClickHouse» и «Метрики».
FILES: platform/clickhouse/03_views.sql, platform/clickhouse/00_users.sql, platform/prometheus/prometheus.yml
INTERFACES: v_etl_last_run, v_dq_last_run, v_recon_24h (ops_reconciliation FINAL); гранты grafana_ro на них; job_name connect, target connect:9404. dm_pipeline_health не меняется.
IMPLEMENTATION NOTES: CONSTRAINTS-профиль для grafana_ro сюда не входит (открытый пункт).
TEST CASES: SQL выполняется на локальном ClickHouse с засеянными ops_*; promtool check config.
DOD:
- [ ] SQL применяется без ошибок на чистой БД
- [ ] prometheus.yml валиден
CHECK: python -c "import yaml;yaml.safe_load(open('platform/prometheus/prometheus.yml'))"
TESTS FIRST: no
REVIEW: optional
DEPENDS ON: нет

## Отчёт junior, попытка 1
STATUS: done
RESULT: Добавлены v_etl_last_run, v_dq_last_run (argMax run_id по started_at/ts) и v_recon_24h (FINAL, 1 день), гранты grafana_ro, job connect:9404 в Prometheus. SQL проверен на chdb.
FILES: platform/clickhouse/03_views.sql, platform/clickhouse/00_users.sql, platform/prometheus/prometheus.yml
ISSUES: test_compose_has_no_gf_install_plugins красный (GF_INSTALL_PLUGINS в docker-compose.yml, файл другого агента); остальные 30 тестов зелёные (pytest tests/test_grafana_config.py, chdb из venv). Коммит не делался по правилам владельца.
