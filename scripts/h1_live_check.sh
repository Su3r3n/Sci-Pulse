#!/usr/bin/env bash
# H1: живая проверка S3 на стенде владельца (Linux/macOS, Docker). Запуск из корня репозитория:
#   bash scripts/h1_live_check.sh 2>&1 | tee h1.log
# Каждый шаг пишет PASS/FAIL с кодом выхода; в конце сводка. Скрипт ничего не удаляет и не трогает тома.
set -uo pipefail

C="docker compose"
RES=()
LOGDIR="${TMPDIR:-/tmp}/h1_logs"
mkdir -p "$LOGDIR"

step() { # step <имя> <команда...>
  local name="$1"; shift
  echo "=== $name"
  "$@" >"$LOGDIR/$name.log" 2>&1
  local rc=$?
  tail -n 5 "$LOGDIR/$name.log"
  if [ "$rc" -eq 0 ]; then RES+=("PASS  $name"); else RES+=("FAIL  $name (код $rc, лог $LOGDIR/$name.log)"); fi
  return 0
}

[ -f .env ] || cp .env.example .env

step 01_build_spark       $C --profile core --profile spark build spark
step 02_build_airflow     $C --profile core --profile full build airflow-init
step 03_build_grafana     $C --profile core build grafana
step 04_build_connect     $C --profile core build connect
step 05_py4j_zip          docker run --rm --entrypoint sh scipulse/spark:3.5.3 -c 'ls /opt/spark/python/lib | grep -q "py4j-.*-src.zip"'
step 06_grafana_plugin    docker run --rm --network none --entrypoint sh scipulse/grafana:11.3.0 -c 'ls /var/lib/grafana-plugins | grep -qi clickhouse'
step 07_jmx_in_connect    docker run --rm --entrypoint sh scipulse/debezium-connect:2.7.3-avro -c 'ls /kafka/jmx/jmx_prometheus_javaagent.jar /kafka/jmx/jmx-exporter.yml'
step 08_up_full           $C --profile core --profile full up -d --wait --wait-timeout 600
step 09_dag_import_errors bash -c "$C exec -T airflow-scheduler airflow dags list-import-errors | tee /dev/stderr | grep -q 'No data found'"
step 10_dags_listed       bash -c "$C exec -T airflow-scheduler airflow dags list -o plain | grep -c -E 'scipulse_etl|iceberg_maintenance|backfill_openalex|dlq_replay' | grep -q '^4$'"
step 11_prometheus_connect bash -c "curl -fsS http://127.0.0.1:9090/api/v1/targets | grep -q '\"job\":\"connect\"'"
step 12_grafana_rules     bash -c "curl -fsS -u \${GF_SECURITY_ADMIN_USER:-admin}:\${GF_SECURITY_ADMIN_PASSWORD:-admin} http://127.0.0.1:3000/api/v1/provisioning/alert-rules | python3 -c 'import json,sys; d=json.load(sys.stdin); sys.exit(0 if len(d)==6 else 1)'"
if ! $C ps --status running --services 2>/dev/null | grep -q '^airflow-scheduler$'; then
  echo "airflow-scheduler не запущен: шаги 13-15 пропущены"
  RES+=("FAIL  13_trigger_etl (airflow-scheduler не запущен, шаги 13-15 пропущены)")
else
  step 13_trigger_etl     bash -c "$C exec -T airflow-scheduler airflow dags unpause scipulse_etl && $C exec -T airflow-scheduler airflow dags trigger scipulse_etl"
  # ожидание завершения прогона до 40 минут; итог по состоянию последнего прогона
  S=none
  for i in $(seq 1 80); do
    S=$($C exec -T airflow-scheduler airflow dags list-runs -d scipulse_etl -o json 2>/dev/null | python3 -c 'import json,sys; d=json.load(sys.stdin); print(d[0]["state"] if d else "none")' 2>/dev/null || echo none)
    case "$S" in success|failed) break;; esac
    sleep 30
  done
  echo "состояние DAG scipulse_etl: $S"
  if [ "$S" = "success" ]; then RES+=("PASS  14_etl_run"); else RES+=("FAIL  14_etl_run (состояние $S)"); fi
  step 15_pipeline_runs   bash -c "$C exec -T clickhouse clickhouse-client --query \"SELECT count() FROM scipulse.ops_pipeline_runs WHERE dag_id='scipulse_etl'\""
fi

echo
echo "================ СВОДКА H1 ================"
printf '%s\n' "${RES[@]}"
echo "Логи шагов: $LOGDIR"
