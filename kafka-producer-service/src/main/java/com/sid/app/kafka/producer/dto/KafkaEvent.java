package com.sid.app.kafka.producer.dto;

import com.fasterxml.jackson.annotation.JsonFormat;
import java.time.Instant;

/**
 * Event envelope written to Kafka as the JSON message value.
 *
 * @param eventId        unique id, the idempotency key for the consumer
 * @param eventType      business event type, for example ORDER_CREATED
 * @param eventTimestamp time the event was created by the producer
 * @param correlationId  id propagated from the originating HTTP request
 * @param sourceService  name of the service that produced the event
 * @param payload        business payload
 */
public record KafkaEvent<T>(
        String eventId,
        String eventType,
        @JsonFormat(shape = JsonFormat.Shape.STRING) Instant eventTimestamp,
        String correlationId,
        String sourceService,
        T payload) {
}
