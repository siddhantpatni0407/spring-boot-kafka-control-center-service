# Kafka Exporter

`danielqsj/kafka-exporter` is started from `docker-compose.yml` (service `kafka-exporter`, port 9308).
It needs no configuration file: it connects to the broker with `--kafka.server=kafka:19092` and
exposes topic, partition offset and consumer group metrics such as

* `kafka_brokers`
* `kafka_topic_partitions{topic}`
* `kafka_topic_partition_current_offset{topic,partition}`
* `kafka_topic_partition_oldest_offset{topic,partition}`
* `kafka_topic_partition_under_replicated_partition{topic,partition}`
* `kafka_consumergroup_current_offset{consumergroup,topic,partition}`
* `kafka_consumergroup_lag{consumergroup,topic,partition}`
* `kafka_consumergroup_members{consumergroup}`

Open http://localhost:9308/metrics to see the live list. Broker level metrics (bytes in/out,
failed requests, controller state) come from the JMX exporter, see `../kafka-jmx`.
