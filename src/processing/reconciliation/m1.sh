#!/bin/bash
# PRC-05: M1, zero unexplained events (docs/test-plan.md#m1-zero-unexplained-events).
#
#   make up, then: src/processing/reconciliation/m1.sh [minutes, default 30]
#
# make reset, a soak-200 run, F1's failures at 10 min (50 corrupt mixed plus a 15 s
# schema change), then a normal-10 cooldown run to end it, then the final pass (which
# waits 30 s after the cooldown's run_started). Exits with the final pass's code: 0 when
# pipeline_loss and unexplained are both 0. The cooldown run keeps streaming afterwards;
# nobody counts it, so /stop it if you like.
set -u
cd "$(dirname "$0")/../../.."
MINUTES=${1:-30}
log() { echo "$(date -u +%H:%M:%S)  $*"; }

make reset >/dev/null
RUN=$(make run-start PROFILE=soak-200 2>&1 | grep -oE "r-[0-9]{8}-[0-9]{4}-[0-9a-f]{6}" | tail -1)
[ -n "$RUN" ] || { log "no run_id from make run-start"; exit 2; }
log "run $RUN started (soak-200, $MINUTES min)"

sleep 600
curl -s -X POST localhost:9001/inject -H 'Content-Type: application/json' \
  -d '{"scenario":"corrupt","params":{"count":50,"mode":"mixed"}}' >/dev/null
curl -s -X POST localhost:9001/inject -H 'Content-Type: application/json' \
  -d '{"scenario":"schema-change","params":{"window_s":15}}' >/dev/null
log "injected F1: corrupt 50 mixed + schema-change 15 s"

sleep $(( MINUTES * 60 - 600 ))
COOL=$(make run-start PROFILE=normal-10 2>&1 | grep -oE "r-[0-9]{8}-[0-9]{4}-[0-9a-f]{6}" | tail -1)
# The connector writes run_started on the first line, just after run-start returns.
for _ in $(seq 30); do
  docker compose exec -T timescaledb psql -U pulse -d pulse -tAc \
    "select 1 from ingest_ledger where run_id = '$COOL' and event = 'run_started'" | grep -q 1 && break
  sleep 1
done
log "$MINUTES min done; cooldown run $COOL started (normal-10), so $RUN has ended"

make recon-final RUN="$RUN"
code=$?
log "final pass exit code $code"
exit $code
