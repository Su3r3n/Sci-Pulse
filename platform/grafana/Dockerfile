# Grafana со встроенным плагином ClickHouse: контейнер стартует без сети.
# Плагины лежат вне тома grafana_data (иначе старый том перекроет /var/lib/grafana/plugins).
# Сборка: docker compose build grafana (контекст ./platform/grafana).
ARG BASE_IMAGE=grafana/grafana:11.3.0
FROM ${BASE_IMAGE}

# 4.14.1 - последняя версия плагина с grafanaDependency ">=9.5.0" (4.15.0+ требуют Grafana >= 11.6.0;
# проверено по src/plugin.json тегов github.com/grafana/clickhouse-datasource).
ARG CH_PLUGIN_VERSION=4.14.1

USER root
RUN mkdir -p /var/lib/grafana-plugins && chown -R 472:0 /var/lib/grafana-plugins
USER 472
ENV GF_PATHS_PLUGINS=/var/lib/grafana-plugins
RUN grafana cli --pluginsDir /var/lib/grafana-plugins plugins install grafana-clickhouse-datasource ${CH_PLUGIN_VERSION}
