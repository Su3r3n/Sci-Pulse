CREATE DATABASE IF NOT EXISTS scipulse;

-- readonly = 2, а не 1: плагин Grafana для ClickHouse в каждом запросе выставляет max_execution_time,
-- а в режиме readonly = 1 любые настройки менять нельзя (code 164). Запись всё равно запрещена: выданы только SELECT.
-- Профиль с CONSTRAINTS: readonly = 2 разрешает менять настройки запроса, поэтому без границ grafana_ro мог бы снять
-- лимиты (max_execution_time = 0). Плагин ставит max_execution_time сам (таймаут запроса <= 60 с): это в границах.
-- OR REPLACE: повторный ch-init обновляет уже существующий профиль.
-- MAX 60 for max_execution_time: the Grafana plugin sends queryTimeout + 3-4 s (measured 30 -> 34, 60 -> 64),
-- so datasources.yml keeps queryTimeout at 50 (tests/test_check_env.py checks the margin).
CREATE SETTINGS PROFILE OR REPLACE grafana_ro_profile
  SETTINGS readonly = 2,
           max_execution_time = 30 MIN 1 MAX 60,
           max_memory_usage = 800000000 MIN 100000000 MAX 1000000000;

CREATE USER IF NOT EXISTS grafana_ro
  IDENTIFIED WITH plaintext_password BY '${CLICKHOUSE_GRAFANA_PASSWORD}'
  SETTINGS PROFILE 'grafana_ro_profile';
-- CREATE ... IF NOT EXISTS не меняет уже существующего пользователя, поэтому профиль назначается ещё и явно
-- (ALTER заменяет прежние настройки пользователя, в том числе голый readonly = 2).
ALTER USER grafana_ro SETTINGS PROFILE 'grafana_ro_profile';

GRANT SELECT ON scipulse.dm_research_trends TO grafana_ro;
GRANT SELECT ON scipulse.dm_hep_software_impact TO grafana_ro;
GRANT SELECT ON scipulse.dm_live_activity TO grafana_ro;
GRANT SELECT ON scipulse.dm_pipeline_health TO grafana_ro;
GRANT SELECT ON scipulse.v_hep_software_impact TO grafana_ro;
GRANT SELECT ON scipulse.v_projects_current TO grafana_ro;
GRANT SELECT ON scipulse.v_repos_current TO grafana_ro;
GRANT SELECT ON scipulse.v_institutions_current TO grafana_ro;
GRANT SELECT ON scipulse.v_project_institutions_current TO grafana_ro;
GRANT SELECT ON scipulse.v_mart_freshness TO grafana_ro;
GRANT SELECT ON scipulse.v_etl_last_run TO grafana_ro;
GRANT SELECT ON scipulse.v_dq_last_run TO grafana_ro;
GRANT SELECT ON scipulse.v_recon_24h TO grafana_ro;
GRANT SELECT ON scipulse.ops_pipeline_runs TO grafana_ro;
GRANT SELECT ON scipulse.ops_dlq_events TO grafana_ro;
GRANT SELECT ON scipulse.ops_dq_results TO grafana_ro;
GRANT SELECT ON scipulse.ops_reconciliation TO grafana_ro;
GRANT SELECT ON scipulse.live_papers_1m TO grafana_ro;
GRANT SELECT ON scipulse.live_code_1m TO grafana_ro;
GRANT SELECT ON scipulse.bench_events TO grafana_ro;
-- M3: обычные VIEW в ClickHouse 24.8 выполняются с правами вызывающего (SQL SECURITY INVOKER),
-- поэтому нужны права и на базовые таблицы, которые читают v_* и dm_live_activity/dm_pipeline_health.
GRANT SELECT ON scipulse.registry_projects TO grafana_ro;
GRANT SELECT ON scipulse.registry_repos TO grafana_ro;
GRANT SELECT ON scipulse.registry_institutions TO grafana_ro;
GRANT SELECT ON scipulse.registry_project_institutions TO grafana_ro;

CREATE USER IF NOT EXISTS spark_writer
  IDENTIFIED WITH plaintext_password BY '${CLICKHOUSE_SPARK_PASSWORD}';

GRANT SELECT, INSERT, ALTER ON scipulse.dm_research_trends TO spark_writer;
GRANT SELECT, INSERT, ALTER, TRUNCATE ON scipulse.dm_research_trends_stage TO spark_writer;
GRANT SELECT, INSERT, ALTER ON scipulse.dm_hep_software_impact TO spark_writer;
GRANT SELECT, INSERT, ALTER, TRUNCATE ON scipulse.dm_hep_software_impact_stage TO spark_writer;
GRANT SELECT, INSERT, ALTER ON scipulse.live_papers_1m TO spark_writer;
GRANT SELECT, INSERT, ALTER, TRUNCATE ON scipulse.live_papers_1m_repair_stage TO spark_writer;
GRANT SELECT, INSERT, ALTER ON scipulse.ops_pipeline_runs TO spark_writer;
GRANT SELECT, INSERT, ALTER ON scipulse.ops_dq_results TO spark_writer;
GRANT SELECT, INSERT, ALTER ON scipulse.ops_reconciliation TO spark_writer;
GRANT SELECT ON scipulse.v_projects_current TO spark_writer;
GRANT SELECT ON scipulse.v_repos_current TO spark_writer;
GRANT SELECT ON scipulse.v_institutions_current TO spark_writer;
GRANT SELECT ON scipulse.v_project_institutions_current TO spark_writer;
GRANT SELECT ON scipulse.v_mart_freshness TO spark_writer;
-- M3: базовые таблицы для v_* (INVOKER), которые читает enrich_projects.py через JDBC.
GRANT SELECT ON scipulse.registry_projects TO spark_writer;
GRANT SELECT ON scipulse.registry_repos TO spark_writer;
GRANT SELECT ON scipulse.registry_institutions TO spark_writer;
GRANT SELECT ON scipulse.registry_project_institutions TO spark_writer;
