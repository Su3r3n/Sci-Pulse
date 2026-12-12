# Grafana со встроенным плагином ClickHouse: контейнер стартует без сети.
# Плагины лежат вне тома grafana_data (иначе старый том перекроет /var/lib/grafana/plugins).
# Сборка: docker compose build grafana (контекст ./platform/grafana).
ARG BASE_IMAGE=grafana/grafana:11.3.0
FROM ${BASE_IMAGE}

# 4.14.0 - последняя версия плагина, опубликованная на grafana.com для Grafana 11.3 (проверено на стенде командой
# `grafana cli plugins list-versions grafana-clickhouse-datasource`: 4.14.0 последняя в списке; 4.14.1 в списке нет,
# хотя тег есть на GitHub, из-за чего сборка падала с plugin.versionNotFound). 4.15.0+ требуют Grafana >= 11.6.0.
ARG CH_PLUGIN_VERSION=4.14.0

USER root
RUN mkdir -p /var/lib/grafana-plugins && chown -R 472:0 /var/lib/grafana-plugins
USER 472
ENV GF_PATHS_PLUGINS=/var/lib/grafana-plugins
RUN grafana cli --pluginsDir /var/lib/grafana-plugins plugins install grafana-clickhouse-datasource ${CH_PLUGIN_VERSION}
