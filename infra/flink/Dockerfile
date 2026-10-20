# Flink 1.20 with PyFlink and the Kafka connector, shared by the JobManager, the
# TaskManager and flink-client. Taken from the Processing pod's T09 spike
# (src/processing/spike/flink/Dockerfile on garima/processing), so the spike job
# runs here unchanged.
#
# Two stages, so the build-only tools (a second JDK, gcc, headers) never reach the
# final image.

# ---------------------------------------------------------------- build
FROM flink:1.20.0-java17 AS build

RUN apt-get update -y \
 && apt-get install -y --no-install-recommends python3 python3-venv python3-dev build-essential openjdk-17-jdk-headless \
 && rm -rf /var/lib/apt/lists/*

# On ARM (Apple silicon) pip compiles pemja from source; it needs JDK headers, which the Flink image (JRE only) lacks.
RUN python3 -m venv /opt/pyflink \
 && JAVA_HOME="$(dirname "$(dirname "$(readlink -f "$(which javac)")")")" \
    /opt/pyflink/bin/pip install --no-cache-dir apache-flink==1.20.0

# ---------------------------------------------------------------- final
FROM flink:1.20.0-java17

# Python runtime only. curl is for the Compose healthchecks.
RUN apt-get update -y \
 && apt-get install -y --no-install-recommends python3 libpython3.10 curl \
 && rm -rf /var/lib/apt/lists/*

# Same base image, so the venv's python links to the same /usr/bin/python3.
COPY --from=build /opt/pyflink /opt/pyflink
ENV PATH=/opt/pyflink/bin:$PATH

# Kafka connector for Flink 1.20, pinned by checksum (matches Maven Central's SHA-1).
ADD --chown=flink:flink \
  --checksum=sha256:1086f3eee73d727e234860fcd03adafc0d76f2fc70a25d39c36427693fff749d \
  https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/flink-sql-connector-kafka-3.3.0-1.20.jar \
  /opt/flink/lib/

# Checkpoint directory. Created here so the named volume mounted over it is owned by flink.
RUN mkdir -p /opt/flink/checkpoints && chown flink:flink /opt/flink/checkpoints
