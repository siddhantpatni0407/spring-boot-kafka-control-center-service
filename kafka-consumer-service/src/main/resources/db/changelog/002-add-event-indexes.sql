--liquibase formatted sql

--changeset kafka-demo:002-add-event-indexes
--comment: The unique index on event_id enforces idempotent processing. The other indexes serve the REST queries.

-- a redelivered Kafka record cannot be stored twice
CREATE UNIQUE INDEX ux_events_event_id ON events (event_id);

-- GET /api/events sorted or filtered by type
CREATE INDEX idx_events_event_type ON events (event_type);

-- GET /api/events/status/{status}
CREATE INDEX idx_events_processing_status ON events (processing_status);

-- lookup of an event by its position in Kafka
CREATE INDEX idx_events_kafka_position ON events (kafka_topic, kafka_partition, kafka_offset);

--rollback DROP INDEX idx_events_kafka_position;
--rollback DROP INDEX idx_events_processing_status;
--rollback DROP INDEX idx_events_event_type;
--rollback DROP INDEX ux_events_event_id;
