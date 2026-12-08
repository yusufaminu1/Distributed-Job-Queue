#!/usr/bin/env bash
# Enqueues a backlog of simulated jobs through the HTTP API, then watches until the
# workers have drained it and reports throughput. Run against `docker compose up`.
#
#   scripts/load-test.sh [jobs] [failureRate] [durationMs]
#   scripts/load-test.sh 100000 0.2 5
set -euo pipefail

JOBS=${1:-100000}
FAILURE_RATE=${2:-0.2}
DURATION_MS=${3:-5}
API=${API:-http://localhost:8080}
BATCH=1000

count() { # count <STATUS> <stats-json>
  echo "$2" | grep -o "\"$1\":[0-9]*" | head -1 | cut -d: -f2
}

job="{\"type\":\"simulated\",\"maxAttempts\":10,\"payload\":{\"durationMs\":$DURATION_MS,\"failureRate\":$FAILURE_RATE}}"
batch_body="{\"jobs\":[$job$(printf ",$job%.0s" $(seq 2 $BATCH))]}"

before=$(curl -fsS "$API/api/stats")
done_before=$(( $(count SUCCEEDED "$before") + $(count DEAD "$before") ))

echo "Enqueueing $JOBS jobs (failureRate=$FAILURE_RATE, durationMs=$DURATION_MS)..."
start=$(date +%s.%N)
for ((sent = 0; sent < JOBS; sent += BATCH)); do
  curl -fsS -o /dev/null -X POST "$API/api/jobs/batch" -H 'Content-Type: application/json' --data-binary @- <<< "$batch_body"
done
enqueued=$(date +%s.%N)
echo "Enqueued in $(awk "BEGIN{printf \"%.1f\", $enqueued - $start}") s; waiting for workers..."

p99=""
while true; do
  stats=$(curl -fsS "$API/api/stats")
  pending=$(count PENDING "$stats"); running=$(count RUNNING "$stats")
  done_now=$(( $(count SUCCEEDED "$stats") + $(count DEAD "$stats") - done_before ))
  printf '\r  done %d / %d   (pending %d, running %d)   ' "$done_now" "$JOBS" "$pending" "$running"
  if [[ -z "$p99" && $(( done_now * 100 )) -ge $(( JOBS * 99 )) ]]; then p99=$(date +%s.%N); fi
  [[ "$pending" == 0 && "$running" == 0 ]] && break
  sleep 1
done
end=$(date +%s.%N)
echo
# Most jobs finish quickly; the last ~1% are the unlucky ones that failed several times
# in a row and are waiting out exponential backoff. Report both numbers.
work99=$(awk "BEGIN{printf \"%.1f\", $p99 - $enqueued}")
elapsed=$(awk "BEGIN{printf \"%.1f\", $end - $enqueued}")
echo "99% of jobs done ${work99} s after enqueue finished => $(awk "BEGIN{printf \"%.0f\", $JOBS * 0.99 / $work99}") jobs/s"
echo "100% done ${elapsed} s after enqueue finished (the tail is retries waiting out backoff)"
echo "Succeeded: $(count SUCCEEDED "$stats")  Dead-lettered: $(count DEAD "$stats")"
