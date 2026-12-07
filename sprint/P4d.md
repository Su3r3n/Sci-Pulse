TASK: P4d — четыре дашборда
TYPE: code
GOAL: research-trends, hep-software-impact, live-activity, pipeline-health.
CONTEXT: docs/plans/wave2-s3-round3-spec.md, раздел 2 «Дашборды». Дашборд Benchmark не делаем.
FILES: platform/grafana/dashboards/*.json, platform/grafana/provisioning/dashboards/dashboards.yml
INTERFACES: uid scipulse-<имя файла>; datasource только uid prometheus или clickhouse; CH-панели читают только объекты с грантом grafana_ro; панели pipeline-health по списку из спеки.
TEST CASES: раздел 4 спеки «Дашборды и алерты».
DOD:
- [ ] 4 валидных JSON с уникальными uid
CHECK: python -c "import json,glob;[json.load(open(f)) for f in glob.glob('platform/grafana/dashboards/*.json')]"
TESTS FIRST: no
REVIEW: optional
DEPENDS ON: P4a
