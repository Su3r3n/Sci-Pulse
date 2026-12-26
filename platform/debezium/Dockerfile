# syntax=docker/dockerfile:1.6
# Kafka Connect image for the registry CDC connector (Р-2: AvroConfluent end to end).
#
#   docker build --build-arg BASE_IMAGE=debezium/connect:2.7.3.Final -t scipulse/connect:local platform/debezium
#  (docker-compose.yml passes BASE_IMAGE from DEBEZIUM_IMAGE)
#
# The stock Debezium image has no Confluent Avro converter, so the converter is copied from the
# Confluent Connect image (same Kafka line as Debezium 2.7). In cp-kafka-connect the converter and
# its dependencies are a flat jar directory, /usr/share/java/kafka-serde-tools (the
# confluent-hub-components directory there is empty). The directory is copied as one plugin, so
# its jars load in their own classloader next to the Debezium plugins. The version is pinned through
# CONFLUENT_VERSION; check it against the Schema Registry version in docker-compose.yml.
ARG BASE_IMAGE=debezium/connect:2.7.3.Final
ARG CONFLUENT_VERSION=7.7.1

FROM confluentinc/cp-kafka-connect:${CONFLUENT_VERSION} AS confluent

FROM ${BASE_IMAGE}
ARG CONFLUENT_VERSION=7.7.1

USER root
COPY --from=confluent /usr/share/java/kafka-serde-tools /kafka/connect/confluent-avro-converter
# Fails the build with a clear message if the pinned version does not ship the converter.
RUN test -f /kafka/connect/confluent-avro-converter/kafka-connect-avro-converter-${CONFLUENT_VERSION}.jar \
    || (echo "AvroConverter ${CONFLUENT_VERSION} not found in cp-kafka-connect:${CONFLUENT_VERSION}" >&2 && exit 1)

# JMX Prometheus javaagent (port 9404, metric debezium_streaming_connected). The jar is pinned by version
# and sha256; ADD --checksum fails the build on a mismatch. Maven Central sha1 of 1.0.1 was checked
# separately: f9c53eb0aa1828c3c9cd7647238563e43a4ed68c.
ARG JMX_EXPORTER_VERSION=1.0.1
ARG JMX_EXPORTER_SHA256=7d61f737fd661610ccc14aea79764faa1ea94a340cbc8f0029b3d2edea3d80c1
RUN mkdir -p /kafka/jmx && chmod 755 /kafka/jmx
ADD --checksum=sha256:${JMX_EXPORTER_SHA256} --chmod=0644 \
    https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/${JMX_EXPORTER_VERSION}/jmx_prometheus_javaagent-${JMX_EXPORTER_VERSION}.jar \
    /kafka/jmx/jmx_prometheus_javaagent.jar
COPY --chmod=0644 jmx-exporter.yml /kafka/jmx/jmx-exporter.yml
ENV KAFKA_OPTS="-javaagent:/kafka/jmx/jmx_prometheus_javaagent.jar=9404:/kafka/jmx/jmx-exporter.yml"

# Credentials for the FileConfigProvider (registry.json) are written here at start-up by the entrypoint.
# /secrets is a path inside the container filesystem, writable by the kafka user; it must not be a
# read-only bind mount.
RUN mkdir -p /secrets && chmod 700 /secrets && chown kafka:kafka /secrets

COPY scipulse-connect-entrypoint.sh connect-task-watchdog.sh /usr/local/bin/
RUN chmod 755 /usr/local/bin/scipulse-connect-entrypoint.sh /usr/local/bin/connect-task-watchdog.sh

USER kafka

ENTRYPOINT ["/usr/local/bin/scipulse-connect-entrypoint.sh"]
CMD ["start"]
