#!/usr/bin/env bash
# PRC-09: run the ADR-0002 rules on Spark and PyFlink and check each. From Git Bash in this folder:
#   ./run.sh spark [none|event]    Spark, without or with an event-time timeout
#   ./run.sh flink                 PyFlink
# Each run builds the input (make_samples.py), runs the job, then check.py on its output.
set -euo pipefail
export MSYS_NO_PATHCONV=1
HERE="$(cd "$(dirname "$0")" && pwd -W 2>/dev/null || pwd)"
ROOT="$(cd "$(dirname "$0")/../../.." && pwd -W 2>/dev/null || pwd)"
W=/repo/src/processing/plan-b-readiness   # the repo is mounted at /repo: make_samples.py reads emulator/
SPARK_IMG=prc09-spark:3.5.3
FLINK_IMG=pulse-flink:1.20.0   # infra/flink/Dockerfile, the pipeline's image

py() { docker run --rm -v "$ROOT:/repo" -w $W --entrypoint python3 $SPARK_IMG "$@"; }

case "${1:-}" in
  spark)
    mode="${2:-none}"
    docker image inspect $SPARK_IMG >/dev/null 2>&1 || docker build -q -t $SPARK_IMG "$HERE/spark"
    py make_samples.py
    rm -rf "output/spark-$mode" "output/spark-$mode-checkpoint"
    docker run --rm -v "$ROOT:/repo" -w $W $SPARK_IMG \
      /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g \
      spark/job.py input/batches "output/spark-$mode" --timeout "$mode"
    if [ "$mode" = event ]; then
      echo "NOTE: --timeout event is expected to FAIL. Spark drops seq 1115 (12.5 s late) below its"
      echo "      watermark, so 'every event kept', 'late' and 'gap_fills' fail (128 of 129 events). See README.md."
    fi
    py check.py "output/spark-$mode"
    ;;
  flink)
    py() { docker run --rm -v "$ROOT:/repo" -w $W --entrypoint python $FLINK_IMG "$@"; }
    py make_samples.py
    rm -rf output/flink
    docker run --rm -v "$ROOT:/repo" -w $W --entrypoint python $FLINK_IMG flink/job.py input/arrivals.jsonl output/flink
    py check.py output/flink
    ;;
  *) sed -n 2,5p "$0"; exit 2 ;;
esac
