# Pulse - Team Drizzle
.DEFAULT_GOAL := help
COMPOSE := docker compose

# No build attestations, so an unchanged image keeps its ID and a second `make up`
# recreates nothing (#71). provenance: false in docker-compose.yml is not enough on
# every Compose version (Compose 5.3.0 still adds them).
export BUILDX_NO_DEFAULT_ATTESTATIONS := 1

help:            ## show this help
	@grep -hE '^[a-z0-9-]+:.*?##' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-14s\033[0m %s\n",$$1,$$2}'

up:              ## start the core stack and submit the thin-slice Flink job (once; FLINK_JOB= to skip)
	$(COMPOSE) up -d --build
	@$(MAKE) --no-print-directory ports

demo:            ## REL-08: the core stack + the Pulse Demo dashboard and its F1/F2 buttons (DEMO_PROFILE=soak-200)
	COMPOSE_FILE=docker-compose.yml:docker-compose.demo.yml $(COMPOSE) up -d --build
	@echo "  demo       http://localhost:$${GRAFANA_PORT:-3000}/d/pulse-demo?kiosk&theme=dark&autofitpanels&_dash.hideTimePicker&_dash.hideLinks   (admin/admin)"
	@echo "  control    http://localhost:$${DEMO_CONTROL_PORT:-9110}/status"
	@echo "  first run  press New run on the dashboard, or: make demo-run"

demo-run:        ## REL-08: start a fresh DEMO_PROFILE run from the demo's control endpoint
	@curl -sf -X POST -H 'X-Grafana-Action: 1' localhost:$${DEMO_CONTROL_PORT:-9110}/new-run && echo

demo-off:        ## REL-08: back to the core stack (stops demo-control; Grafana without the demo)
	COMPOSE_FILE=docker-compose.yml:docker-compose.demo.yml $(COMPOSE) stop demo-control
	$(COMPOSE) up -d --build

tools:           ## start the core stack plus the operator console
	$(COMPOSE) --profile tools up -d --build
	@echo "  console  http://localhost:$${CONSOLE_PORT:-8080}"

comparison:      ## start Spark for the engine comparison (reads valid-events; run the core stack too)
	$(COMPOSE) --profile comparison up -d --build spark
	@echo "  spark ui http://localhost:$${SPARK_UI_PORT:-4040}  (writes telemetry_spark, telemetry_spark_1m)"

comparison-drop: ## drop Spark's comparison tables (stop Spark first; it recreates them on start)
	$(COMPOSE) exec -T timescaledb psql -U pulse -d pulse -c \
	  "DROP MATERIALIZED VIEW IF EXISTS telemetry_spark_1m; DROP TABLE IF EXISTS telemetry_spark;"

comparison-bench: ## PRC-06: Flink pipeline, Spark slice, Flink slice (~4.5 h). Own project, starts fresh: COMPOSE_PROJECT_NAME=pulse-bench make comparison-bench
	$(COMPOSE) --profile comparison build spark
	bash src/processing/comparison/bench.sh

down:            ## stop everything, Spark included, keep volumes
	$(COMPOSE) --profile comparison down

clean:           ## stop everything, Spark included, and delete ALL volumes, Kafka's data included
	$(COMPOSE) --profile comparison down -v

logs:            ## follow all logs
	$(COMPOSE) logs -f

topics:          ## list the kafka topics
	$(COMPOSE) exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

tail-raw:        ## tail raw-events
	$(COMPOSE) exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
	  --bootstrap-server localhost:9092 --topic raw-events --max-messages 10

counts:          ## how many messages are in each topic
	@for t in raw-events ingest-ledger valid-events dlq-events; do \
	  n=$$($(COMPOSE) exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh \
	       --bootstrap-server localhost:9092 --topic $$t 2>/dev/null | awk -F: '{s+=$$3} END{print s+0}'); \
	  printf "  %-14s %6s messages\n" "$$t" "$$n"; done

reset:           ## RULE 1 - clear injected failures before a measured run
	@curl -s -X POST localhost:$${EMULATOR_CONTROL_PORT:-9001}/reset && echo "  failures cleared"

run-start:       ## start a run: make run-start PROFILE=soak-200 (prints the new run_id)
	@test -n "$(PROFILE)" || { echo "  usage: make run-start PROFILE=<emulator preset>"; exit 1; }
	$(COMPOSE) run --rm pulsectl run start --profile $(PROFILE)

dlq-replay:      ## replay DLQ rows (ADR-0009): make dlq-replay ARGS="--run <run_id> --reason missing_field"
	@test -n "$(ARGS)" || { echo "  usage: make dlq-replay ARGS=\"--run <run_id> [--reason CODE] [--since TS] [--until TS] [--retry] [--dry-run]\""; exit 1; }
	$(COMPOSE) run --rm pulsectl dlq replay $(ARGS)

recon-final:     ## PRC-05: final reconciliation pass for a run: make recon-final RUN=<run_id> (after the next run_started; exit 1 if any unexplained, 2 if the run has not ended)
	@test -n "$(RUN)" || { echo "  usage: make recon-final RUN=<run_id>"; exit 1; }
	$(COMPOSE) run --rm --no-deps reconciliation python -u reconcile.py --run $(RUN) --final

preflight:       ## RULE 3 - confirm no stale process is holding our ports
	@for p in $${EMULATOR_DATA_PORT:-9000} $${EMULATOR_CONTROL_PORT:-9001} $${KAFKA_PORT:-29092} \
	         $${CONSOLE_PORT:-8080} $${FLINK_UI_PORT:-8082} $${TIMESCALEDB_PORT:-5432} \
	         $${PROMETHEUS_PORT:-9090} $${GRAFANA_PORT:-3000} $${SPARK_UI_PORT:-4040}; do \
	  if lsof -nP -iTCP:$$p -sTCP:LISTEN >/dev/null 2>&1; then \
	    echo "  port $$p IS IN USE:"; lsof -nP -iTCP:$$p -sTCP:LISTEN | tail -n +2 | sed 's/^/    /'; \
	  else echo "  port $$p free"; fi; done

mem:             ## what the stack is actually using
	@docker info --format '  docker allocation: {{.MemTotal}} bytes' 2>/dev/null
	@docker stats --no-stream --format '  {{.Name}}\t{{.MemUsage}}\t{{.CPUPerc}}'

ports:           ## where everything is
	@echo "  emulator data     tcp  localhost:$${EMULATOR_DATA_PORT:-9000}   (in-network: emulator:9000)"
	@echo "  emulator control  http localhost:$${EMULATOR_CONTROL_PORT:-9001} (in-network: emulator:9001)"
	@echo "  kafka             tcp  localhost:$${KAFKA_PORT:-29092}          (in-network: kafka:9092)"
	@echo "  flink ui          http://localhost:$${FLINK_UI_PORT:-8082}      (in-network: flink-jobmanager:8081)"
	@echo "  timescaledb       tcp  localhost:$${TIMESCALEDB_PORT:-5432}           (in-network: timescaledb:5432, db/user pulse)"
	@echo "  prometheus        http://localhost:$${PROMETHEUS_PORT:-9090}      (in-network: prometheus:9090)"
	@echo "  grafana           http://localhost:$${GRAFANA_PORT:-3000}      (in-network: grafana:3000, admin/admin)"
	@echo "  spark ui          http://localhost:$${SPARK_UI_PORT:-4040}      (comparison profile only: make comparison)"

targets:         ## which Prometheus scrape targets are up (REL-03)
	@curl -fsS localhost:$${PROMETHEUS_PORT:-9090}/api/v1/targets | python3 -c 'import json,sys; [print("  %-6s %-15s %s" % (t["health"], t["labels"]["job"], t["scrapeUrl"])) for t in json.load(sys.stdin)["data"]["activeTargets"]]'

psql:            ## open a psql shell on TimescaleDB
	$(COMPOSE) exec timescaledb psql -U pulse -d pulse

db-reset:        ## re-apply the schema: drop ONLY the TimescaleDB volume (Kafka's data stays)
	$(COMPOSE) rm -sf timescaledb
	docker volume rm -f pulse_timescaledb-data
	$(COMPOSE) up -d --wait timescaledb
	$(COMPOSE) restart ingest-sink    # it refills dlq_events and ingest_ledger from Kafka
	@echo "  schema re-applied from src/storage-serving/timescaledb/init/"

flink-run:       ## submit a PyFlink job from src/processing/: make flink-run JOB=<job>.py
	@test -n "$(JOB)" || { echo "  usage: make flink-run JOB=<path under src/processing/>"; exit 1; }
	$(COMPOSE) run --rm flink-client run -m flink-jobmanager:8081 -d -py /opt/pulse/processing/$(JOB)

flink-jobs:      ## list the jobs on the Flink cluster
	$(COMPOSE) run --rm flink-client list -m flink-jobmanager:8081

f1:              ## REL-04: F1 bad-data burst, timed (RUNS=3, PROFILE=soak-200)
	python3 src/reliability-devops/drills/drill.py f1 --runs $(or $(RUNS),3) --profile $(or $(PROFILE),soak-200)

f2:              ## REL-04: F2 Flink TaskManager killed, timed (RUNS=3, PROFILE=soak-200)
	python3 src/reliability-devops/drills/drill.py f2 --runs $(or $(RUNS),3) --profile $(or $(PROFILE),soak-200)

bench:           ## REL-06: the unified bench: make bench ARGS="soak" (see src/tools/bench/README.md)
	python3 src/tools/bench/bench.py $(or $(ARGS),--help)

config:          ## validate docker-compose.yml
	$(COMPOSE) config -q && echo "  docker-compose.yml is valid"

.PHONY: help up tools comparison comparison-drop comparison-bench down clean logs topics tail-raw counts reset dlq-replay preflight mem ports targets psql db-reset flink-run flink-jobs f1 f2 bench config recon-final
