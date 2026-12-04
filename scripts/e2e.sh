#!/usr/bin/env bash
# End-to-end check against the running stack: build and start the services, send traffic, hard-kill
# the consumer mid-run, then verify every acknowledged ping is stored exactly once and run the
# integration tests. Used by CI. With GOCOVERDIR set (an absolute path), the services and the
# integration tests record coverage there (go tool covdata reads it; CI reports internal/ only).
# Usage: docker compose up -d --wait && scripts/e2e.sh [seconds]
set -euo pipefail
cd "$(dirname "$0")/.."

seconds=${1:-60}
python=${PYTHON:-python3}
out=tmp/e2e
ext=$(go env GOEXE)
cover=${GOCOVERDIR:+-cover -coverpkg=./internal/...}
rm -rf "$out"; mkdir -p "$out" bin ${GOCOVERDIR:+"$GOCOVERDIR"}
set -a; . ./.env; set +a

# $cover is unquoted on purpose: empty, or two flags. Each service's own main package is instrumented
# too: without it Go installs no coverage hook and the service records nothing.
for svc in ingest consumer mapapi; do go build ${cover:+$cover,./cmd/$svc} -o "bin/$svc$ext" "./cmd/$svc"; done

pids=()
start() { "./bin/$1$ext" >>"$out/$1.log" 2>&1 & pids+=($!); }
# Waiting lets the services shut down cleanly, which is when they write their coverage.
cleanup() { kill "${pids[@]}" 2>/dev/null || true; wait; }
trap cleanup EXIT
wait_for() {
  for _ in $(seq 60); do curl -fsS -o /dev/null "$1" && return; sleep 1; done
  echo "timed out waiting for $1" >&2; exit 1
}
lag() { docker compose exec -T redpanda rpk group describe fleet-consumer | awk '/TOTAL-LAG/ {print $2}'; }

start ingest; start consumer; consumer=$!; start mapapi
wait_for http://127.0.0.1:8080/readyz
wait_for http://127.0.0.1:9101/healthz
wait_for http://127.0.0.1:8090/healthz

(cd simulator && "$python" -m fleet_sim --vehicles 200 --rate 1 --duration "$seconds" --ack-log "../$out/acks.txt") &
sim=$!
sleep $((seconds / 2))
kill -9 "$consumer"
echo "hard-killed the consumer; restarting"
start consumer
wait "$sim"

for _ in $(seq 90); do [ "$(lag)" = "0" ] && break; sleep 2; done
[ "$(lag)" = "0" ] || { echo "consumer lag did not reach 0" >&2; tail -n 50 "$out/consumer.log" >&2; exit 1; }

docker compose cp "$out/acks.txt" timescaledb:/tmp/acks.txt
docker compose exec -T timescaledb psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -X -q <scripts/verify.sql
FLEET_INTEGRATION=1 go test -count=1 $cover -run Integration ./internal/consumer/ ./internal/mapapi/ \
  ${GOCOVERDIR:+-args -test.gocoverdir="$GOCOVERDIR"}
