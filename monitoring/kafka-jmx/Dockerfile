# Apache Kafka (KRaft) with the Prometheus JMX exporter attached as a Java agent.
# The agent serves broker JMX metrics as Prometheus text on port 7071 (see kafka-broker.yml).
FROM apache/kafka:3.9.1

USER root
ADD --chmod=644 https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/1.0.1/jmx_prometheus_javaagent-1.0.1.jar /opt/jmx-exporter/jmx_prometheus_javaagent.jar
COPY --chmod=644 kafka-broker.yml /opt/jmx-exporter/kafka-broker.yml
RUN chmod 755 /opt/jmx-exporter
USER appuser
