TASK: P4b — образ Grafana и блок compose
TYPE: code
GOAL: Grafana со встроенным плагином ClickHouse, старт без сети.
CONTEXT: docs/plans/wave2-s3-round3-spec.md, раздел 1 «P4» (образ). База grafana/grafana:11.3.0 уже скачана владельцем.
FILES: platform/grafana/Dockerfile, docker-compose.yml (только блок grafana)
INTERFACES: плагины в /var/lib/grafana-plugins (вне тома), GF_INSTALL_PLUGINS убрать, четыре GF_* из спеки; image: scipulse/grafana:11.3.0 + build. CH_PLUGIN_VERSION закрепить (проверить версию на репозитории плагина).
IMPLEMENTATION NOTES: правки compose после P2c, чтобы не было конфликтов.
TEST CASES: docker compose config проходит.
DOD:
- [ ] Dockerfile и блок compose по контракту
CHECK: docker compose --profile core config -q
TESTS FIRST: no
REVIEW: optional
DEPENDS ON: P2c
