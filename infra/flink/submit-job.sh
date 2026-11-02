#!/bin/bash
# Run by the flink-job service on every `make up` (#71): submits $FLINK_JOB unless a job
# named $FLINK_JOB_NAME is already active, so a second `make up` never starts a second copy.
# FLINK_JOB= (empty) skips the submit, for example to start a different job by hand.
set -euo pipefail
JM=flink-jobmanager:8081

if [ -z "${FLINK_JOB:-}" ]; then
  echo "FLINK_JOB is empty: not submitting a job"
  exit 0
fi

# Any job of that name that is not finished counts, including one still starting or restarting.
active=$(curl -fsS "http://$JM/jobs/overview" | python3 -c '
import json, sys
done = {"FINISHED", "CANCELED", "FAILED"}
jobs = json.load(sys.stdin)["jobs"]
print(sum(1 for j in jobs if j["name"] == sys.argv[1] and j["state"] not in done))
' "$FLINK_JOB_NAME")

if [ "$active" -gt 0 ]; then
  echo "$FLINK_JOB_NAME is already running: not submitting another copy"
  exit 0
fi

echo "submitting $FLINK_JOB ($FLINK_JOB_NAME)"
exec flink run -m "$JM" -d -py "/opt/pulse/processing/$FLINK_JOB"
