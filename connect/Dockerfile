# Kafka Connect worker with the JDBC connector (sink used here); nothing is installed on the host.
ARG CP_VERSION=7.9.4
FROM confluentinc/cp-kafka-connect:${CP_VERSION}
ARG JDBC_CONNECTOR_VERSION=10.9.10
RUN confluent-hub install --no-prompt confluentinc/kafka-connect-jdbc:${JDBC_CONNECTOR_VERSION}
