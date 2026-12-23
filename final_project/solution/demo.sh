#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

dc() { docker compose "$@"; }
run() { dc exec -T airflow "$@"; }
sql() {
  dc exec -T clickhouse sh -c '
    exec clickhouse-client --user "$CLICKHOUSE_USER" \
      --password "$CLICKHOUSE_PASSWORD" --format TSVRaw --query "$1"
  ' sh "$1"
}
check() {
  local actual
  actual="$(sql "$1")"
  if [[ "$actual" != "$2" ]]; then
    printf 'Expected [%s], got [%s]\nQuery: %s\n' "$2" "$actual" "$1" >&2
    exit 1
  fi
}
wait_archive() {
  local i output
  for ((i=0; i<60; i++)); do
    output="$(run python -m cinema.control status)"
    if [[ "$output" == *"cinema.events: $1 Kafka offsets archived"* &&
          "$output" == *"cinema.profile_changes: $2 Kafka offsets archived"* ]]; then
      printf '%s\n' "$output"
      return
    fi
    sleep 2
  done
  printf 'Unexpected archive counters: %s\n' "$output" >&2
  return 1
}
wait_live() {
  local i
  for ((i=0; i<60; i++)); do
    [[ "$(sql 'SELECT sum(view_count) FROM cinema.live_minute')" == "$1" ]] && return
    sleep 2
  done
  printf 'ClickHouse did not ingest %s unique views\n' "$1" >&2
  return 1
}
replay() {
  run python /starter/replay_kafka.py --dataset /inputs/fixture \
    --bootstrap-servers kafka:9092 --rate 0 "$@"
}
test_dag() {
  run airflow dags test cinema_dwh "$1" --conf "$2"
}

[[ "$(run printenv DATASET)" == fixture ]]
wait_archive 0 0
check 'SELECT count() FROM cinema.commits' 0
run airflow dags pause cinema_dwh
run python -m cinema.control catalogue

replay --until-arrival 2026-01-04T00:00:00Z
wait_archive 26 8
wait_live 19
check 'SELECT sum(view_count), sum(watch_seconds) FROM cinema.report_minute' $'19\t3021'

period='{"start":"2026-01-01T00:00:00Z","end":"2026-01-03T00:00:00Z"}'
test_dag '2026-01-04T00:00:00+00:00' "$period"
check 'SELECT t FROM cinema.watermark' '2026-01-03 00:00:00'
check 'SELECT sum(view_count) FROM cinema.history_minute' 17
check 'SELECT sum(view_count), sum(watch_seconds) FROM cinema.report_minute' $'19\t3021'
check "SELECT count() FROM cinema.report_country_tier WHERE day='2026-01-01' AND country='KZ'" 0

repeat='{"start":"2026-01-01T00:00:00Z","end":"2026-01-03T00:00:00Z","snapshot_id":"manual__2026-01-04T00:00:00+00:00"}'
test_dag '2026-01-04T00:01:00+00:00' "$repeat"
check 'SELECT sum(view_count), sum(watch_seconds) FROM cinema.report_minute' $'19\t3021'
check 'SELECT count() FROM (SELECT minute, content_id FROM cinema.report_minute GROUP BY ALL HAVING count() > 1)' 0

replay --from-arrival 2026-01-04T00:00:00Z
wait_archive 28 9
wait_live 20
check 'SELECT sum(view_count), sum(watch_seconds) FROM cinema.report_minute' $'19\t3021'
test_dag '2026-01-04T00:02:00+00:00' "$period"
check 'SELECT t FROM cinema.watermark' '2026-01-03 00:00:00'
check 'SELECT sum(view_count), sum(watch_seconds) FROM cinema.report_minute' $'20\t3141'
check "SELECT view_count, watch_seconds FROM cinema.report_country_tier WHERE day='2026-01-01' AND country='KZ' AND subscription_tier='basic'" $'4\t597'
printf 'PASS: live, first publication, repeat, late data, watermark and historical join\n'
