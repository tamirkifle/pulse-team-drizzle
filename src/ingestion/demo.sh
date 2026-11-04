#!/usr/bin/env bash
#
# ING-02 demo: what the connector already guarantees, with no consumer in the
# system. Five segments, each asserting one clause of a contract. The talking
# points are in DEMO.md.
#
#   ./src/ingestion/demo.sh              pause between segments (live demo)
#   ./src/ingestion/demo.sh --no-pause   run straight through (paste into a PR)
#
# Needs the stack up (`make up`). Do not run `make tools` alongside it: the
# console is a second reader of port 9000 (runbook RULE 4).
#
set -uo pipefail

cd "$(dirname "$0")/../.." || exit 1

PAUSE=true
[ "${1:-}" = "--no-pause" ] && PAUSE=false

KAFKA="docker compose exec -T kafka /opt/kafka/bin"
BS="--bootstrap-server localhost:9092"
CTRL="localhost:${EMULATOR_CONTROL_PORT:-9001}"
FAILED=0

ok()  { printf '  \033[32mPASS\033[0m  %s\n' "$1"; }
bad() { printf '  \033[31mFAIL\033[0m  %s\n' "$1"; FAILED=$((FAILED + 1)); }
assert() { if "${@:2}"; then ok "$1"; else bad "$1"; fi; }

segment()  { printf '\n\033[1m== %s\033[0m\n\n' "$1"; }
takeaway() {
  printf '\n  \033[36m-> %s\033[0m\n' "$1"
  if [ "$PAUSE" = true ]; then printf '\n  [Enter] '; read -r _; fi
  return 0
}

jq_field() { python3 -c "import json,sys; print(json.load(sys.stdin)[\"$1\"])"; }

# Wait until the connector is attached again. Grepping the log for "disconnected:"
# is not enough: that fires the instant the socket closes, i.e. at the START of an
# emulator restart, so the next segment would run while the source is still coming
# back and read a counter that resets under it.
wait_for_reconnect() {
  for _ in $(seq 1 60); do
    if [ "$(curl -s --max-time 2 "$CTRL/status" 2>/dev/null | jq_field connected_clients 2>/dev/null)" = "1" ]; then
      return 0
    fi
    sleep 1
  done
  return 1
}

# Kafka must never be left paused. A Ctrl-C inside segment 5 would otherwise
# look like a broken stack to whoever runs this next.
cleanup() {
  if [ "$(docker inspect -f '{{.State.Paused}}' pulse-kafka 2>/dev/null)" = "true" ]; then
    printf '\n  unpausing pulse-kafka\n'
    docker unpause pulse-kafka >/dev/null
  fi
}
trap cleanup EXIT INT TERM


# ------------------------------------------------------------------ preflight
segment "Preflight"
docker compose ps --format '{{.Service}} {{.State}}' | sed 's/^/  /'
running=$(docker compose ps --services --filter status=running | tr '\n' ' ')
case "$running" in
  *connector*) ok "the connector is running" ;;
  *)           bad "the connector is not running - run 'make up' first"; exit 1 ;;
esac
curl -s -X POST "$CTRL/reset" >/dev/null && ok "injected failures cleared (RULE 1)"


# ------------------------------------------------------------------ segment 1
segment "1/5  Partitioning is decided by the key, not by chance"
offsets=$($KAFKA/kafka-get-offsets.sh $BS --topic raw-events 2>/dev/null)
printf '%s\n' "$offsets" | sed 's/^/  /'
partitions=$(printf '%s\n' "$offsets" | grep -c ':' )
assert "raw-events has 3 partitions" test "$partitions" -eq 3

printf '\n  where the next few lines off the wire actually landed:\n'
$KAFKA/kafka-console-consumer.sh $BS --topic raw-events \
  --max-messages 12 --timeout-ms 25000 \
  --property print.partition=true --property print.offset=true \
  --property print.key=true --property print.value=false 2>/dev/null \
| sed 's/^/    /'

printf '\n  which devices each partition owns:\n'
# read each partition on its own: a --from-beginning consume with --max-messages
# drains one partition first and would show a biased sample. The last 200 of
# each, not the earliest, so an old volume (lines from before today's keys)
# does not need a `make down -v` first.
end_of() { printf '%s\n' "$offsets" | awk -F: -v p="$1" '$2 == p {print $3}'; }
roster=$(for p in 0 1 2; do
  e=$(end_of "$p"); o=$(( ${e:-0} > 200 ? ${e:-0} - 200 : 0 ))
  $KAFKA/kafka-console-consumer.sh $BS --topic raw-events \
    --partition "$p" --offset "$o" --max-messages 200 --timeout-ms 20000 \
    --property print.key=true --property print.value=false 2>/dev/null \
  | sort -u | sed "s/^/$p /"
done)
printf '%s\n' "$roster" \
  | awk 'NF {d[$1] = d[$1] " " $2; n[$1]++} END {for (p in d) printf "    partition %s (%d devices):%s\n", p, n[p], d[p]}' \
  | sort
devices=$(printf '%s\n' "$roster" | awk 'NF {print $2}' | sort -u | grep -c .)
spread=$(printf '%s\n' "$roster" | awk 'NF {c[$2]++} END {for (k in c) if (c[k] > 1) print k}')
assert "each of the $devices devices lives in exactly one partition" test -z "$spread"

takeaway "With a null key those three numbers would be near-equal and one device's events would scatter across all three partitions. Kafka only orders within a partition, so that ordering would be lost for good - no consumer could rebuild it. Partitioning needs no consumer: it was settled the moment the line was produced."


# ------------------------------------------------------------------ segment 2
segment "2/5  Every header the contract names, and nothing in the value"
sample=$($KAFKA/kafka-console-consumer.sh $BS --topic raw-events \
           --from-beginning --max-messages 3 --timeout-ms 20000 \
           --property print.headers=true --property print.key=true 2>/dev/null)
printf '%s\n' "$sample" | cut -c1-160 | sed 's/^/  /'
for h in source_id run_id connection_id origin line_no ingested_at; do
  case "$sample" in *"$h:"*) ok "header $h is set" ;; *) bad "header $h is missing" ;; esac
done
case "$sample" in
  *"flags:"*)    bad "flags should be omitted on a normal line, not sent empty" ;;
  *)             ok "flags is omitted on a normal line (nullable headers are never sent empty)" ;;
esac
case "$sample" in
  *"replay_of:"*) bad "replay_of should be absent until ING-06 replays" ;;
  *)              ok "replay_of is absent (ING-06 sets it)" ;;
esac

printf '\n  injecting 50 mixed corrupt events, then looking for a garbage line ...\n'
curl -s -X POST "$CTRL/inject" -H 'Content-Type: application/json' \
     -d '{"scenario":"corrupt","params":{"count":50,"mode":"mixed"}}' >/dev/null
garbage=$($KAFKA/kafka-console-consumer.sh $BS --topic raw-events \
            --max-messages 200 --timeout-ms 30000 \
            --property print.headers=true --property print.key=true 2>/dev/null \
          | grep -m1 'NOT-JSON' || true)
if [ -n "$garbage" ]; then
  printf '  %s\n' "$(printf '%s' "$garbage" | cut -c1-160)"
  gkey=$(printf '%s' "$garbage" | awk -F'\t' '{print $2}')
  case "$gkey" in
    pulse-dev-*) ok "a garbage line is keyed to its own device ($gkey), not to 'unknown'" ;;
    *)           bad "a garbage line fell back to key '$gkey'" ;;
  esac
else
  printf '  no garbage line in this window - the 50 events may be out-of-range only\n'
fi

takeaway "All metadata rides on headers, and the value was not touched. Even a garbage line yields its device id by a byte scan, so it stays ordered in that device's partition and can be replayed later."


# ------------------------------------------------------------------ segment 3
segment "3/5  The value is still a valid event"
PY=.venv/bin/python
[ -x "$PY" ] || PY=python3
if ! $PY -c "import pytest, confluent_kafka" 2>/dev/null; then
  bad "pytest is not installed for $PY"
  printf '  python3 -m venv .venv && .venv/bin/pip install -r tests/requirements.txt -r src/ingestion/requirements.txt\n'
else
  $PY -m pytest tests/smoke/test_stack.py \
      -k "satisfies_the_contract or lifecycle_is_in_the_ledger" -q 2>&1 | sed 's/^/  /'
  rc=${PIPESTATUS[0]}
  assert "the two contract smoke tests pass" test "$rc" -eq 0
fi

takeaway "This is why the metadata cannot go in the value: schema.json is additionalProperties:false, so one extra field and the line stops being an event the rest of the pipeline recognises. That test is the guard on this decision."


# ------------------------------------------------------------------ segment 4
segment "4/5  The ledger is a timeline, not an event stream"
format_ledger() {
  python3 -c '
import json, sys
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    d = json.loads(line)
    print("  %-22s %s  %s %s" % (d["event"], d["logged_at"],
                                 d.get("connection_id", "-"), d.get("reason", "")))'
}

# The tail, not the head: this topic grows by a few records per run, so a
# --from-beginning window would stop showing what just happened.
show_ledger_tail() {
  local end start n
  end=$($KAFKA/kafka-get-offsets.sh $BS --topic ingest-ledger 2>/dev/null | awk -F: '{print $3}')
  start=$((end - $1))
  [ "$start" -lt 0 ] && start=0
  n=$((end - start))
  [ "$n" -le 0 ] && return 0
  $KAFKA/kafka-console-consumer.sh $BS --topic ingest-ledger \
    --partition 0 --offset "$start" --max-messages "$n" --timeout-ms 15000 2>/dev/null \
  | format_ledger
}

ledger_end() { $KAFKA/kafka-get-offsets.sh $BS --topic ingest-ledger 2>/dev/null | awk -F: '{print $3}'; }
since_ledger() {   # every ledger record from offset $1 to the end
  local n=$(( $(ledger_end) - $1 ))
  [ "$n" -le 0 ] && return 0
  $KAFKA/kafka-console-consumer.sh $BS --topic ingest-ledger \
    --partition 0 --offset "$1" --max-messages "$n" --timeout-ms 15000 2>/dev/null
}

printf '  the last few records, from this connector process:\n'
show_ledger_tail 3
case "$(since_ledger $(( $(ledger_end) - 50 > 0 ? $(ledger_end) - 50 : 0 )))" in
  *'"logged_at"'*) ok "the timestamp field is logged_at, not ts" ;;
  *)               bad "logged_at is missing" ;;
esac

mark=$(ledger_end)
conn_before=$(docker compose logs connector 2>&1 | grep -c 'connected to ')
printf '\n  restarting the emulator to force a real disconnect ...\n'
docker compose restart emulator >/dev/null 2>&1
assert "the connector reattached to the source" wait_for_reconnect
conn_after=$(docker compose logs connector 2>&1 | grep -c 'connected to ')
assert "it opened a new connection, not a resumed one" test "$conn_after" -gt "$conn_before"

printf '\n  waiting for the gap record (10 s after the reconnect) ...\n'
for _ in $(seq 1 30); do
  since_ledger "$mark" | grep -q '"event": "gap"' && break
  sleep 1
done
printf '\n  what the restart wrote to the ledger:\n'
outage=$(since_ledger "$mark")
printf '%s\n' "$outage" | format_ledger
case "$outage" in
  *'"event": "stream_disconnected"'*) ok "the outage is recorded with a reason" ;;
  *)                                  bad "no stream_disconnected record" ;;
esac
case "$outage" in
  *'"event": "stream_connected"'*) ok "and so is the reconnect, under a new connection_id, with down_s" ;;
  *)                               bad "no reconnect record" ;;
esac
case "$outage" in
  *'"event": "gap"'*) ok "and a gap record says exactly which seqs we missed" ;;
  *)                  bad "no gap record" ;;
esac

takeaway "This topic has one partition, so the order of the topic is the order of events. A seq gap across every device is either our outage or a source dropout, and only this timeline tells them apart - which is the precondition for M1, zero unexplained events."


# ------------------------------------------------------------------ segment 5
segment "5/5  Kafka can disappear without the connector being evicted"
before=$($KAFKA/kafka-get-offsets.sh $BS --topic raw-events 2>/dev/null \
         | awk -F: '{s += $3} END {print s + 0}')
printf '  raw-events before: %s records\n\n' "$before"
docker pause pulse-kafka >/dev/null
printf '  pulse-kafka PAUSED. Polling the emulator only - a `docker compose exec`\n'
printf '  into a paused container would hang.\n\n'
clients_ok=0
rising_ok=0
prev=0
for i in 1 2 3 4 5 6; do
  sleep 5
  st=$(curl -s "$CTRL/status")
  c=$(printf '%s' "$st" | jq_field connected_clients)
  e=$(printf '%s' "$st" | jq_field events_emitted)
  printf '    +%2ds  connected_clients=%s  events_emitted=%s\n' "$((i * 5))" "$c" "$e"
  [ "$c" = "1" ] || clients_ok=1
  [ "$e" -lt "$prev" ] && rising_ok=1
  prev=$e
done
docker unpause pulse-kafka >/dev/null
printf '\n  pulse-kafka resumed.\n'
assert "connected_clients stayed 1 for the whole 30 s - we were never evicted" \
       test "$clients_ok" -eq 0
# a counter that goes backwards means the emulator restarted under us, which
# would void everything this segment claims
assert "events_emitted only rose - the source did not restart under us" \
       test "$rising_ok" -eq 0

for _ in $(seq 1 30); do
  $KAFKA/kafka-broker-api-versions.sh $BS >/dev/null 2>&1 && break
  sleep 1
done
after=$($KAFKA/kafka-get-offsets.sh $BS --topic raw-events 2>/dev/null \
        | awk -F: '{s += $3} END {print s + 0}')
printf '  raw-events after:  %s records (+%s)\n' "$after" "$((after - before))"
assert "the buffered lines reached Kafka once it came back" test "$after" -gt "$before"
drops=$($KAFKA/kafka-console-consumer.sh $BS --topic ingest-ledger \
          --from-beginning --max-messages 50 --timeout-ms 10000 2>/dev/null \
        | grep -c producer_drops || true)
assert "no producer_drops record: nothing was lost" test "$drops" -eq 0

takeaway "Kafka was gone for 30 s and the emulator never saw us fall behind, because produce() is asynchronous, a full queue drops and accounts rather than stalling, and nothing ever blocks the socket thread. That is the whole reason the connector is thin."


# -------------------------------------------------------------------- summary
printf '\n================================================================\n'
if [ "$FAILED" -eq 0 ]; then
  printf '  \033[32mALL ASSERTIONS PASSED\033[0m\n'
else
  printf '  \033[31m%d ASSERTION(S) FAILED\033[0m\n' "$FAILED"
fi
cat <<'NOTE'

  Not shown, and not claimed:
    - T1.2 proper needs a 120 s pause and a 0-seq-gap check; this was 30 s.
    - T1.1 needs a 30-minute soak-200 run.
    - T1.8 needs ING-09's run start, so every run_id here is `warmup`.
    - The gap record, eviction_detected and the /status watchdog are ING-03.
NOTE
exit $((FAILED > 0 ? 1 : 0))
