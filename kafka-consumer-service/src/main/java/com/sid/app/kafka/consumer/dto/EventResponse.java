package com.sid.app.kafka.consumer.dto;

import com.sid.app.kafka.consumer.entity.EventProcessingStatus;
import java.time.Instant;

/** Read model of a stored event. JPA entities are never exposed through the API. */
public record EventResponse(
        Long id,
        String eventId,
        String eventType,
        String eventPayload,
        String correlationId,
        String sourceService,
        String kafkaTopic,
        int kafkaPartition,
        long kafkaOffset,
        EventProcessingStatus processingStatus,
        Instant receivedAt,
        Instant processedAt,
        String errorMessage,
        Instant createdAt,
        Instant updatedAt) {
}
