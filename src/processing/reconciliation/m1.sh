#!/bin/bash
# PRC-05: M1, zero unexplained events (docs/test-plan.md#m1-zero-unexplained-events).
#
#   make up, then: src/processing/reconciliation/m1.sh [minutes, default 30]
#
# make reset, a soak-200 run, F1's failures at 10 min (50 corrupt mixed plus a 15 s
# schema change), the stream stopped at the end, then the final pass. Exits with the
# final pass's code: 0 when pipeline_loss and unexplained are both 0.
# Stopping the stream disconnects the connector, so the last tick of some devices can
# show as O5 with the connector's gap record as evidence.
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
curl -s -X POST localhost:9001/stop >/dev/null
log "$MINUTES min done; stream stopped, waiting 40 s to settle"
sleep 40

make recon-final RUN="$RUN"
code=$?
curl -s -X POST localhost:9001/start >/dev/null
log "final pass exit code $code; stream started again"
exit $code
