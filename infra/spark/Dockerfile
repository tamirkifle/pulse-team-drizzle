# Spark 3.5.3 with the Kafka source and sink baked in, for the engine comparison
# only (ADR-0006, `comparison` profile). Same Spark version as the PRC-06 spike
# (src/processing/engine-comparison/) and PRC-09. The base image is multi-arch
# (amd64 and arm64), so it runs on Apple silicon and x86 laptops alike.
#
# The PRC-06 spike fetched the connector at start-up with --packages. Baking it in
# means a fresh clone runs with no download at submit time (ADR-0008).
FROM apache/spark:3.5.3-python3

# spark-sql-kafka and the three jars it needs that the base image lacks. The rest
# of its dependencies (lz4, snappy, zstd, slf4j, hadoop client) already ship in
# /opt/spark/jars. Pinned by checksum (each matches Maven Central's SHA-1).
ADD --chown=spark:spark \
  --checksum=sha256:195a2bb70a614d75cf81530ead790b20d9c1e7d4ae5b424048d0e0c41c14dc9c \
  https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar \
  /opt/spark/jars/
ADD --chown=spark:spark \
  --checksum=sha256:bcdeb0839671c9032d07be21d19b02faaa556369a7b3ab1a568ce34071b6ce53 \
  https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
  /opt/spark/jars/
ADD --chown=spark:spark \
  --checksum=sha256:9d0a9058c8ede79db6e54ae378ed16fe8d1bead2894635a4aa6aa0b7981668c6 \
  https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
  /opt/spark/jars/
ADD --chown=spark:spark \
  --checksum=sha256:ea0505ee7515e58b1ac0e686e4d1a5d9f7d808e251a61bc371aa0595b9963f83 \
  https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
  /opt/spark/jars/

# The slice stores each event in TimescaleDB, as Flink does (spark_slice.py). Spark's
# own JDBC writer cannot upsert, so the job writes with psycopg, the driver and
# version the Python services use (src/ingestion/requirements.txt).
USER root
RUN pip3 install --no-cache-dir "psycopg[binary]==3.2.3"
USER 185
