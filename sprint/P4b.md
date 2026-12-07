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

## Отчёт junior, попытка 1
STATUS: done
RESULT: platform/grafana/Dockerfile (плагины в /var/lib/grafana-plugins, GF_PATHS_PLUGINS) и блок grafana в compose (build, image scipulse/grafana:11.3.0, GF_INSTALL_PLUGINS убран, 4 GF_*). CH_PLUGIN_VERSION=4.14.1: по plugin.json тегов github.com/grafana/clickhouse-datasource (через git ls-remote) это последняя версия с grafanaDependency >=9.5.0; 4.15.0+ требуют >=11.6. grafana.com недоступен (прокси 403), наличие zip на grafana.com не проверено. `docker compose --profile core config -q` rc=0.
FILES: platform/grafana/Dockerfile, docker-compose.yml
ISSUES: сборку и `docker run --network none` проверить на стенде.
