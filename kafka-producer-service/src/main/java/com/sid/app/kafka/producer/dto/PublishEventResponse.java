package com.sid.app.kafka.producer.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.time.Instant;

/**
 * Result of a publish call. {@code partition} and {@code offset} are only known for SYNC publishing
 * (status PUBLISHED). ASYNC calls return status ACCEPTED because the broker has not answered yet.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record PublishEventResponse(
        String eventId,
        String correlationId,
        String eventType,
        String topic,
        String key,
        Integer partition,
        Long offset,
        Instant publishedAt,
        PublishMode mode,
        String status) {
}
