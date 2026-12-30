package com.sid.app.kafka.consumer.dto;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;

/**
 * Event envelope as written by the producer service.
 *
 * <p>The payload stays a {@link JsonNode} so the consumer can store the original JSON and decide
 * per event type how to interpret it. Unknown fields are ignored, which lets the producer add
 * fields without breaking this consumer.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record KafkaEventMessage(
        String eventId,
        String eventType,
        @JsonFormat(shape = JsonFormat.Shape.STRING) Instant eventTimestamp,
        String correlationId,
        String sourceService,
        JsonNode payload) {
}
