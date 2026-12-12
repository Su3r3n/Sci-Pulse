#!/usr/bin/env bash
# Single entry point for ETL steps: bash /opt/etl/steps.sh <step> [args...]
# The last stdout line is always rows_out=<int> (the job's last such line, else 0);
# the exit code is the job's exit code. Unknown step / no step: exit 2.
set -euo pipefail

SPARK_SUBMIT="${SPARK_HOME:-/opt/spark}/bin/spark-submit --master local[*] --conf spark.driver.memory=2g"
JOBS_DIR="${SCIPULSE_JOBS_DIR:-/opt/spark/jobs}"
DQ_DIR="${SCIPULSE_DQ_DIR:-/opt/spark/dq}"
HARVESTER_BIN="${HARVESTER_BIN:-/usr/local/bin/harvester}"
export PYTHONPATH="$JOBS_DIR${PYTHONPATH:+:$PYTHONPATH}"

STEPS="harvest bronze_ingest bronze_to_silver enrich_projects link_entities dq_silver gold_trends gold_impact dq_gold reconcile maintenance_rewrite maintenance_expire maintenance_orphans backfill_openalex replay_dlq"

# Run a command, pass its stdout through, then print rows_out=<int>; keep its exit code.
run_job() {
  local out rc=0 n
  out="$(mktemp)"
  "$@" | tee "$out" || rc=$?
  rc="${rc:-0}"
  n="$(grep -E '^rows_out=[0-9]+$' "$out" | tail -n 1 || true)"
  rm -f "$out"
  echo "${n:-rows_out=0}"
  return "$rc"
}

spark_job() { run_job $SPARK_SUBMIT "$@"; }

step_harvest() {
  local mode=()
  [ "${HARVESTER_MODE:-}" = "--offline" ] && mode=(--offline)
  # Один проход и выход: у harvester нет подкоманды harvest (допустимы run, replay-dlq или флаги), а без --once он
  # работает как демон и не завершается. Имя шага в аргументы harvester не попадает.
  run_job "$HARVESTER_BIN" run --once ${mode[@]+"${mode[@]}"} "$@"
}
step_bronze_ingest() { spark_job "$JOBS_DIR/bronze_ingest.py" "$@"; }
step_bronze_to_silver() { spark_job "$JOBS_DIR/bronze_to_silver.py" "$@"; }
step_enrich_projects() { spark_job "$JOBS_DIR/enrich_projects.py" "$@"; }
step_link_entities() { spark_job "$JOBS_DIR/link_entities.py" "$@"; }
step_dq_silver() {
  local approve=()
  [ -n "${DQ_APPROVED_BY:-}" ] && approve=(--accept-row-count --approved-by "$DQ_APPROVED_BY")
  spark_job "$DQ_DIR/dq_run.py" --suites "${DQ_SILVER_SUITES:-silver_papers,silver_code,silver_links}" --fail-on error ${approve[@]+"${approve[@]}"} "$@"
}
step_gold_trends() { spark_job "$JOBS_DIR/silver_to_gold_trends.py" "$@"; }
step_gold_impact() { spark_job "$JOBS_DIR/silver_to_gold_impact.py" "$@"; }
step_dq_gold() { spark_job "$DQ_DIR/dq_run.py" --suites "${DQ_GOLD_SUITES:-gold_post}" --fail-on error "$@"; }
step_reconcile() { spark_job "$JOBS_DIR/reconcile.py" "$@"; }
step_maintenance_rewrite() { spark_job "$JOBS_DIR/maintenance.py" --action rewrite "$@"; }
step_maintenance_expire() { spark_job "$JOBS_DIR/maintenance.py" --action expire "$@"; }
step_maintenance_orphans() { spark_job "$JOBS_DIR/maintenance.py" --action orphans "$@"; }
step_backfill_openalex() {
  spark_job "$JOBS_DIR/backfill_openalex.py" --snapshot-path "${SNAPSHOT_PATH:-}" --filter "${FILTER:-}" ${MONTH:+--month "$MONTH"} "$@"
}
step_replay_dlq() {
  local dry=()
  [ "${DRY_RUN:-}" = "true" ] && dry=(--dry-run)
  run_job "$HARVESTER_BIN" replay-dlq --reason "${REASON:-}" --since "${SINCE:-}" ${dry[@]+"${dry[@]}"}
}

step="${1:-}"
if [ -z "$step" ] || ! [[ " $STEPS " == *" $step "* ]]; then
  echo "usage: steps.sh <step> [args...]; unknown step: '${step}'; steps: $STEPS" >&2
  exit 2
fi
shift
"step_$step" "$@"
