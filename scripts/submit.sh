#!/bin/sh
set -eu

fail() {
  printf '%s\n' "$1" >&2
  exit 2
}

topic=
savepoint=
checkpoint=
bounded=

while [ "$#" -gt 0 ]; do
  case "$1" in
    --topic|--savepoint)
      case "${2:-}" in ''|-*) fail "$1 requires a value" ;; esac
      case "$1" in
        --topic) topic=$2 ;;
        --savepoint) savepoint=$2 ;;
      esac
      shift 2
      ;;
    --no-checkpoint) checkpoint=--no-checkpoint; shift ;;
    --bounded) bounded=--bounded; shift ;;
    -h|--help)
      printf '%s\n' 'Usage: ./scripts/submit.sh --topic NAME [--bounded | --savepoint PATH] [--no-checkpoint]'
      exit 0
      ;;
    *) fail "Unknown option: $1 (see --help)" ;;
  esac
done

case "$topic" in
  ''|.|..|*[!a-zA-Z0-9._-]*) fail '--topic must be a valid non-empty Kafka topic name' ;;
esac
[ "${#topic}" -le 249 ] || fail '--topic exceeds Kafka’s 249-character limit'
[ -z "$bounded" ] || [ -z "$savepoint" ] ||
  fail '--bounded cannot restore a savepoint'

cd "$(dirname "$0")/.."
exec </dev/null
for service in kafka jobmanager taskmanager clickhouse; do
  container=$(docker compose ps --status running -q "$service")
  [ -n "$container" ] || fail "Stack is not ready ($service). Run make up first."
done
exec 9>"${TMPDIR:-/tmp}/nyc-flink-submit-$container.lock"
flock -n 9 || fail 'Another Flink submission is in progress for this stack'

jobs=$(docker compose exec -T jobmanager curl -fsS http://127.0.0.1:8081/jobs/overview)
active=$(printf '%s' "$jobs" | python3 -c '
import json
import sys

terminal = {"FINISHED", "FAILED", "CANCELED", "SUSPENDED"}
print(sum(job["state"] not in terminal for job in json.load(sys.stdin)["jobs"]))
')
[ "$active" = 0 ] || fail 'Stop the active Flink job with a savepoint before submitting another'

clickhouse_query() {
  docker compose exec -T clickhouse clickhouse-client --query "$1"
}

job_dir=/opt/flink/local-job
python_files="$job_dir/trip_schema.py,$job_dir/trip_operators.py"
python_files="$python_files,$job_dir/clickhouse_sink.py,$job_dir/http_insert.py"
if [ -z "$savepoint" ]; then
  for table in trip_events trips_completed_1m; do
    first_row=$(clickhouse_query "SELECT 1 FROM nyc.$table LIMIT 1")
    [ -z "$first_row" ] ||
      fail "Destination nyc already has data. Restore a savepoint or use a fresh Compose project."
  done
fi
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
  --create --if-not-exists --topic "$topic" --partitions 1 --replication-factor 1

set --
if [ -n "$checkpoint" ]; then set -- "$@" "$checkpoint"; fi
if [ -n "$bounded" ]; then set -- "$@" "$bounded"; fi
if [ -n "$savepoint" ]; then
  finalized_through=$(clickhouse_query \
    "SELECT toUnixTimestamp64Milli(max(window_start)) + 59999 FROM nyc.trips_completed_1m HAVING count() > 0")
  if [ -n "$finalized_through" ]; then set -- "$@" --finalized-through "$finalized_through"; fi
fi
set -- -py "$job_dir/nyc_trips.py" -pyfs "$python_files" --topic "$topic" "$@"
if [ -n "$savepoint" ]; then set -- -s "$savepoint" "$@"; fi
exec docker compose exec -T jobmanager flink run -d "$@"
