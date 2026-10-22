# Processing

**Pod:** Processing. [docs/plan/tasks.md](../../docs/plan/tasks.md) lists the people, and [`.github/CODEOWNERS`](../../.github/CODEOWNERS) requests their reviews.

Flink job reading `valid-events`: event-time windows, late-event flagging,
deduplication, and an idempotent upsert into TimescaleDB.
Spark runs the same rule on the same input for the comparison slice only.

See the correctness model in [ADR-0002](../../docs/decisions/adr/0002-correctness-model.md), the engine choice in [ADR-0006](../../docs/decisions/adr/0006-stream-processing-stack.md), and the [valid-events](../../docs/contracts/valid-events.md) and [database](../../docs/contracts/database.md) contracts.

**Where your files go in the stack:** submit a job in this folder with `make flink-run JOB=<job>.py`. It runs from the `flink-client` container, where this folder is mounted at `/opt/pulse/processing`. See [deployment](../../docs/architecture/deployment.md#where-each-pods-files-go).

## Layout

| Path | What |
|---|---|
| `job/print_valid_events.py` | PRC-01 PyFlink job: reads `valid-events`, parses each value, prints it |
| `job/valid_event.py` | The `valid-events` value as a dataclass. Pure Python, unit-tested in `tests/unit/test_valid_event.py` |
| `tools/produce_example.py` | Sends the contract example to `valid-events`, until the validator (ING-04) produces real ones |
| `flink/Dockerfile` | Temporary: a copy of REL-02's `infra/flink/Dockerfile` (#49) |
| `docker-compose.flink.yml` | Temporary: REL-02's Flink services and `flink-client` (#49), as an overlay on the team compose file |

## PRC-01: run the spike

Once REL-02 (#49) is merged, from the repo root:

```bash
make up
make flink-run JOB=job/print_valid_events.py
```

Until then, Flink runs as an overlay on the team Kafka. The overlay copies #49's
services, so these are the same commands `make` runs:

```bash
F="-f docker-compose.yml -f src/processing/docker-compose.flink.yml"
docker compose $F up -d --build kafka topics flink-jobmanager flink-taskmanager
docker compose $F run --rm flink-client run -m flink-jobmanager:8081 -d \
  -py /opt/pulse/processing/job/print_valid_events.py
```

The job ships `valid_event.py` to the TaskManager itself (`add_python_file`), so no
`-pyfs` is needed. The first build takes a few minutes (it installs PyFlink).

On Windows, if `topics` fails with `set: pipefail: invalid option name`, Git checked
out `infra/kafka/create-topics.sh` with CRLF line endings (`core.autocrlf=true`).
Re-check it out with LF:
`rm infra/kafka/create-topics.sh && git -c core.autocrlf=false checkout -- infra/kafka/create-topics.sh`.

Then send the contract example. From the host, with `confluent-kafka` installed:

```bash
python src/processing/tools/produce_example.py --count 3
```

Or with no local Python, from a container on the `pulse` network:

```bash
docker run --rm --network pulse_pulse -v "$PWD:/repo" python:3.12-slim sh -c \
  "pip install -q confluent-kafka==2.6.1 && python /repo/src/processing/tools/produce_example.py --bootstrap kafka:9092 --count 3"
```

`print()` writes to the **TaskManager's** stdout, not to the terminal that submitted the job:

```bash
docker compose $F logs flink-taskmanager | grep PARSED     # after #49: docker compose logs ...
# PARSED ValidEvent(device_id='pulse-dev-003', ts='2026-10-15T18:02:11.201Z', seq=412, ...)
```

- Flink UI: http://localhost:8082 (8081 stays free, see [deployment](../../docs/architecture/deployment.md))
- Stop: `docker compose $F down`

A value whose field set differs from the contract prints as `UNPARSED (...)`, and the
job keeps running.

The job checkpoints every 10 s (at-least-once; `CHECKPOINT_MS` changes it), and the
source commits its offsets to the `prc-01-print` group on each checkpoint. A fresh
submit resumes from those offsets, so it does not print the topic again; the first
submit, with no offsets yet, starts at the earliest one. Restoring state from a
checkpoint after a TaskManager kill is PRC-04.

The Flink UI may show one or two failed checkpoints right after a submit ("triggering
task ... is not being executed"). That is the task still starting its Python worker
(about 20 s); the checkpoints after it complete.

`docker logs` keeps a container's output across restarts, so after a Docker restart
the earlier lines are still there; `docker compose logs -t` shows when each was printed.

**After #49 is merged:** delete `docker-compose.flink.yml` and `flink/`.
