#!/usr/bin/env bash
# Flink vs Spark on the narrow slice. Run from Git Bash in this folder:
#   ./run_all.sh setup          start Kafka, build the tools image, warm the Spark package cache
#   ./run_all.sh latency <run>  both engines read the SAME real-time replay of the recorded emulator data
#   ./run_all.sh tput <run>     each engine (one at a time) chews through the same preloaded synthetic topic
#   ./run_all.sh teardown
set -euo pipefail
export MSYS_NO_PATHCONV=1
HERE="$(cd "$(dirname "$0")" && pwd -W 2>/dev/null || pwd)"
NET=bench
FLINK_IMG=flink:1.20.0-java17             # same base and connector as the pipeline (infra/flink/Dockerfile, #49)
SPARK_IMG=apache/spark:3.5.3-python3
KAFKA_JAR=flink-sql-connector-kafka-3.3.0-1.20.jar
CKPT=bench-flink-ckpt                     # Flink checkpoint volume, shared by JobManager and TaskManager
TPUT_DEVICES=1000
TPUT_SECS=3000

kt() { docker exec bk /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 "$@"; }
topic() { kt --create --if-not-exists --topic "$1" --partitions 2 --replication-factor 1 >/dev/null; }
tools() { docker run --rm --network $NET -v "$HERE/data:/data" -v "$HERE/results:/results" bench-tools "$@"; }

start_flink() {   # $1 in-topic  $2 out-topic
  docker volume rm $CKPT >/dev/null 2>&1 || true    # each run starts without old checkpoints
  docker run --rm -v $CKPT:/ckpt --entrypoint sh bench-tools -c 'chown 9999:9999 /ckpt'   # owned by the flink user
  docker run -d --name fjm --network $NET --network-alias jm --memory 1200m \
    -e FLINK_PROPERTIES=$'jobmanager.rpc.address: jm\njobmanager.memory.process.size: 1024m\nstate.checkpoints.dir: file:///ckpt' \
    -v $CKPT:/ckpt -v "$HERE/jars:/jars" -v "$HERE/flink:/job" $FLINK_IMG jobmanager >/dev/null
  docker run -d --name ftm --network $NET --cpus 2 --memory 2g \
    -e FLINK_PROPERTIES=$'jobmanager.rpc.address: jm\ntaskmanager.numberOfTaskSlots: 2\ntaskmanager.memory.process.size: 1800m\nstate.checkpoints.dir: file:///ckpt' \
    -v $CKPT:/ckpt $FLINK_IMG taskmanager >/dev/null
  sed "s/__IN__/$1/g; s/__OUT__/$2/g; s/__GROUP__/flink-$1/g" flink/job.sql.template > flink/run.sql
  for i in $(seq 1 60); do docker exec fjm curl -sf localhost:8081/taskmanagers 2>/dev/null | grep -q '"slotsNumber":2' && break; sleep 2; done
  docker exec fjm ./bin/sql-client.sh -j /jars/$KAFKA_JAR -f /job/run.sql >/dev/null
  for i in $(seq 1 60); do docker exec fjm curl -sf localhost:8081/jobs/overview | grep -q '"state":"RUNNING"' && break; sleep 1; done
  echo "flink running: $1 -> $2"
}

start_spark() {   # $1 in-topic  $2 out-topic  [$3 maxOffsetsPerTrigger]
  docker run -d --name spk --network $NET --cpus 2 --memory 2g --user root \
    -v "$HERE/spark:/job" -v bench-ivy:/ivy $SPARK_IMG \
    /opt/spark/bin/spark-submit --driver-memory 1500m --conf spark.jars.ivy=/ivy \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 /job/job.py "$@" >/dev/null
  for i in $(seq 1 90); do docker exec spk bash -c 'curl -sf localhost:4040/api/v1/applications' 2>/dev/null | grep -q pulse && break; sleep 2; done
  sleep 5
  echo "spark running: $1 -> $2"
}

stop_engines() { docker rm -f fjm ftm spk >/dev/null 2>&1 || true; }

sample_stats() {  # $1 label  $2.. containers ; runs until killed
  local f="results/stats_$1.csv"; echo "t,name,cpu,mem" > "$f"
  while true; do
    docker stats --no-stream --format '{{.Name}},{{.CPUPerc}},{{.MemUsage}}' "${@:2}" 2>/dev/null | sed "s/^/$(date +%s),/" >> "$f"
    sleep 2
  done
}

case "${1:-}" in
setup)
  docker network create $NET >/dev/null 2>&1 || true
  docker rm -f bk >/dev/null 2>&1 || true
  docker run -d --name bk --network $NET --network-alias kafka --memory 1g \
    -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
    -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
    -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://kafka:9092 \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
    -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka:9093 \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
    -e KAFKA_HEAP_OPTS="-Xmx512m -Xms512m" apache/kafka:3.8.0 >/dev/null
  for i in $(seq 1 60); do kt --list >/dev/null 2>&1 && break; sleep 2; done
  docker build -q -t bench-tools tools >/dev/null
  mkdir -p jars
  [ -f jars/$KAFKA_JAR ] || curl -sSfL -o jars/$KAFKA_JAR https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/$KAFKA_JAR
  mkdir -p results
  # warm the Spark --packages cache so later start-up times are comparable
  topic warmup-in; start_spark warmup-in warmup-out; stop_engines
  echo "setup done"
  ;;
latency)
  R=${2:-1}; IN=lat-in-$R
  topic $IN; topic lat-out-flink-$R; topic lat-out-spark-$R
  start_flink $IN lat-out-flink-$R
  start_spark $IN lat-out-spark-$R
  sample_stats latency-$R ftm fjm spk & SP=$!
  tools replay $IN
  tools latency lat-out-flink-$R flink-$R &
  tools latency lat-out-spark-$R spark-$R
  wait %2 2>/dev/null || true
  kill $SP; stop_engines
  tools compare flink-$R spark-$R
  ;;
tput)
  R=${2:-1}; IN=tput-in-$R
  topic $IN
  tools bulk $IN $TPUT_DEVICES $TPUT_SECS
  topic tput-out-flink-$R; topic tput-out-spark-$R
  start_flink $IN tput-out-flink-$R
  sample_stats tput-flink-$R ftm fjm & SP=$!
  tools tput tput-out-flink-$R flink-$R $TPUT_DEVICES
  kill $SP; stop_engines
  start_spark $IN tput-out-spark-$R 200000
  sample_stats tput-spark-$R spk & SP=$!
  tools tput tput-out-spark-$R spark-$R $TPUT_DEVICES
  kill $SP; stop_engines
  ;;
teardown)
  stop_engines; docker rm -f bk >/dev/null 2>&1 || true; docker volume rm $CKPT >/dev/null 2>&1 || true; docker network rm $NET >/dev/null 2>&1 || true
  ;;
*) echo "usage: $0 setup|latency <run>|tput <run>|teardown"; exit 1 ;;
esac
