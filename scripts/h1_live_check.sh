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
# После `up --wait` dag-processor ещё разбирает файлы: пока DAG нет в базе, `dags unpause` отвечает
# «No paused DAGs were found» с кодом 0, затем DAG создаётся на паузе и прогон навсегда остаётся queued.
# Поэтому до шагов 09-13 ждём (до 5 минут), пока все четыре DAG появятся в `airflow dags list`.
DAGS_RE='scipulse_etl|iceberg_maintenance|backfill_openalex|dlq_replay'
for i in $(seq 1 30); do
  n=$($C exec -T airflow-scheduler airflow dags list -o plain 2>/dev/null | grep -c -E "$DAGS_RE")
  [ "${n:-0}" -ge 4 ] && break
  sleep 10
done
step 09_dag_import_errors bash -c "$C exec -T airflow-scheduler airflow dags list-import-errors | tee /dev/stderr | grep -q 'No data found'"
step 10_dags_listed       bash -c "$C exec -T airflow-scheduler airflow dags list -o plain | grep -c -E '$DAGS_RE' | grep -q '^4$'"
step 11_prometheus_connect bash -c "curl -fsS http://127.0.0.1:9090/api/v1/targets | grep -q '\"job\":\"connect\"'"
step 12_grafana_rules     bash -c "curl -fsS -u \${GF_SECURITY_ADMIN_USER:-admin}:\${GF_SECURITY_ADMIN_PASSWORD:-admin} http://127.0.0.1:3000/api/v1/provisioning/alert-rules | grep -o '\"title\"' | wc -l | grep -q '^ *10\$'"
# Сид реестра (решение владельца 2026-12-15): без проектов link_entities и gold_impact дают 0 строк и горит MartStale.
# Идемпотентно; Python на хосте не нужен. Ключ берётся из .env и в лог не пишется.
REG_KEY=$(grep -E '^REGISTRY_API_KEY=' .env 2>/dev/null | tail -1 | cut -d= -f2-)
# Git Bash на Windows переписывает /r/... в R:/...: отключаем это и берём путь в виде C:/... (pwd -W).
HOST_PWD=$(pwd -W 2>/dev/null || pwd)
step 12a_seed_registry   env MSYS_NO_PATHCONV=1 docker run --rm --network scipulse_scipulse -v "$HOST_PWD/reference:/r:ro" \
  -e SEED_URL=http://registry:8080 -e REGISTRY_API_KEY="${REG_KEY:-scipulse-registry-dev-key-change-me}" \
  python:3.12-alpine python /r/seed_registry.py
if ! $C ps --status running --services 2>/dev/null | grep -q '^airflow-scheduler$'; then
  echo "airflow-scheduler не запущен: шаги 13-15 пропущены"
  RES+=("FAIL  13_trigger_etl (airflow-scheduler не запущен, шаги 13-15 пропущены)")
else
  # unpause возвращает 0, даже если DAG ещё не в базе: проверяем, что пауза действительно снята, и только потом trigger.
  step 13_trigger_etl     bash -c "$C exec -T airflow-scheduler airflow dags unpause scipulse_etl && $C exec -T airflow-scheduler airflow dags details scipulse_etl -o plain | grep -E '^is_paused +False' && $C exec -T airflow-scheduler airflow dags trigger scipulse_etl"
  # ожидание завершения прогона до 40 минут; итог по состоянию последнего прогона
  S=none
  for i in $(seq 1 80); do
    S=$($C exec -T airflow-scheduler airflow dags list-runs scipulse_etl -o json 2>/dev/null | grep -o '"state": *"[a-z_]*"' | head -1 | sed 's/.*"\([a-z_]*\)"$/\1/'); S="${S:-none}"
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
