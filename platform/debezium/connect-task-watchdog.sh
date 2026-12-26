#!/bin/sh
# Restarts FAILED connectors and tasks through the Kafka Connect REST API. Debezium does not retry a task that
# failed while Postgres was still starting (seen after a Docker restart): the container stays healthy, but CDC
# is stopped until somebody restarts the task. The replication slot keeps the position, so nothing is lost.
#
#   connect-task-watchdog.sh          check every WATCHDOG_INTERVAL seconds (started by the entrypoint)
#   connect-task-watchdog.sh --once   one check, then exit
#
# A permanent failure (bad configuration) is retried forever; the alert CdcDisconnected reports it.
set -u

URL="${WATCHDOG_CONNECT_URL:-http://localhost:8083}"
INTERVAL="${WATCHDOG_INTERVAL:-30}"

check() {
  names="$(curl -sf -m 5 "$URL/connectors" 2>/dev/null | tr -d '[]" ' | tr ',' '\n')" || return 0
  for name in $names; do
    if curl -sf -m 5 "$URL/connectors/$name/status" 2>/dev/null | grep -q '"state" *: *"FAILED"'; then
      echo "connect-task-watchdog: $name has a FAILED connector or task, restarting"
      curl -sf -m 10 -o /dev/null -X POST "$URL/connectors/$name/restart?includeTasks=true&onlyFailed=true" \
        || echo "connect-task-watchdog: restart request for $name failed, will retry"
    fi
  done
}

if [ "${1:-}" = "--once" ]; then
  check
  exit 0
fi

while :; do
  sleep "$INTERVAL"
  check
done
