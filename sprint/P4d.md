TASK: P4d — четыре дашборда
TYPE: code
GOAL: МИНИМУМ (решение владельца): только pipeline-health; остальные три отложены.
CONTEXT: docs/plans/wave2-s3-round3-spec.md, раздел 2 «Дашборды». Дашборд Benchmark не делаем.
FILES: platform/grafana/dashboards/*.json, platform/grafana/provisioning/dashboards/dashboards.yml
INTERFACES: uid scipulse-<имя файла>; datasource только uid prometheus или clickhouse; CH-панели читают только объекты с грантом grafana_ro; панели pipeline-health по списку из спеки.
TEST CASES: раздел 4 спеки «Дашборды и алерты».
DOD:
- [ ] валидный JSON pipeline-health
CHECK: python -c "import json,glob;[json.load(open(f)) for f in glob.glob('platform/grafana/dashboards/*.json')]"
TESTS FIRST: no
REVIEW: optional
DEPENDS ON: P4a

## Отчёт junior, попытка 1
STATUS: done
RESULT: Дашборд scipulse-pipeline-health, 9 панелей (up harvester, CDC, lag ch_*, доля DLQ, dm_pipeline_health, v_mart_freshness, v_etl_last_run, v_dq_last_run, v_recon_24h); провайдер dashboards.yml, путь /var/lib/grafana/dashboards как в compose.
FILES: platform/grafana/dashboards/pipeline-health.json, platform/grafana/provisioning/dashboards/dashboards.yml
ISSUES: test_compose_has_no_gf_install_plugins красный (GF_INSTALL_PLUGINS в docker-compose.yml, файл другого агента); остальные 30 тестов зелёные (pytest tests/test_grafana_config.py, chdb из venv). Коммит не делался по правилам владельца.
