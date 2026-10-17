# Flink 1.20 with PyFlink and the Kafka connector, shared by the JobManager and
# the TaskManager. Taken from the Processing pod's T09 spike
# (src/processing/spike/flink/Dockerfile on garima/processing), so the spike job
# runs here unchanged. curl is added for the Compose healthchecks.
FROM flink:1.20.0-java17

RUN apt-get update -y \
 && apt-get install -y --no-install-recommends python3 python3-pip python3-dev build-essential openjdk-17-jdk-headless curl \
 && rm -rf /var/lib/apt/lists/* \
 && ln -s /usr/bin/python3 /usr/bin/python

# On ARM (Apple silicon) pip compiles pemja from source; it needs JDK headers, which the Flink image (JRE only) lacks.
RUN JAVA_HOME="$(dirname "$(dirname "$(readlink -f "$(which javac)")")")" \
    pip3 install --no-cache-dir apache-flink==1.20.0

# Kafka connector for Flink 1.20 (from Maven Central).
ADD --chown=flink:flink \
  https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/flink-sql-connector-kafka-3.3.0-1.20.jar \
  /opt/flink/lib/

# Checkpoint directory. Created here so the named volume mounted over it is owned by flink.
RUN mkdir -p /opt/flink/checkpoints && chown flink:flink /opt/flink/checkpoints
