package com.sid.app.kafka.consumer.mapper;

import com.sid.app.kafka.consumer.dto.EventResponse;
import com.sid.app.kafka.consumer.dto.KafkaEventMessage;
import com.sid.app.kafka.consumer.dto.OrderPayload;
import com.sid.app.kafka.consumer.dto.RecordContext;
import com.sid.app.kafka.consumer.entity.EventEntity;
import com.sid.app.kafka.consumer.entity.EventProcessingStatus;
import com.sid.app.kafka.consumer.entity.OrderEntity;
import java.time.Instant;
import org.springframework.stereotype.Component;

/** Maps between the Kafka message, JPA entities and API DTOs. */
@Component
public class EventMapper {

    /**
     * Builds the row for a successfully processed event: the original JSON payload plus the Kafka
     * coordinates (topic, partition, offset) the message was read from.
     */
    public EventEntity toProcessedEntity(KafkaEventMessage message, RecordContext context, Instant processedAt) {
        return EventEntity.builder()
                .eventId(message.eventId())
                .eventType(message.eventType())
                .eventPayload(message.payload() == null ? "null" : message.payload().toString())
                .correlationId(message.correlationId())
                .sourceService(message.sourceService())
                .kafkaTopic(context.topic())
                .kafkaPartition(context.partition())
                .kafkaOffset(context.offset())
                .processingStatus(EventProcessingStatus.PROCESSED)
                .receivedAt(context.receivedAt())
                .processedAt(processedAt)
                .build();
    }

    /** Builds the business row of an ORDER_CREATED event. */
    /** Turns a stored FAILED event into a PROCESSED one after it was replayed and processed successfully. */
    public EventEntity applyReprocessed(EventEntity entity, KafkaEventMessage message, RecordContext context,
                                        Instant processedAt) {
        entity.setEventType(message.eventType());
        entity.setEventPayload(message.payload() == null ? "null" : message.payload().toString());
        entity.setKafkaTopic(context.topic());
        entity.setKafkaPartition(context.partition());
        entity.setKafkaOffset(context.offset());
        entity.setProcessingStatus(EventProcessingStatus.PROCESSED);
        entity.setReceivedAt(context.receivedAt());
        entity.setProcessedAt(processedAt);
        entity.setErrorMessage(null);
        return entity;
    }

    public OrderEntity toOrderEntity(String eventId, OrderPayload payload) {
        return OrderEntity.builder()
                .orderId(payload.orderId())
                .eventId(eventId)
                .customerId(payload.customerId())
                .productId(payload.productId())
                .quantity(payload.quantity())
                .amount(payload.amount())
                .build();
    }

    /** Converts an entity to the API model, so JPA entities are never exposed through REST. */
    public EventResponse toResponse(EventEntity entity) {
        return new EventResponse(
                entity.getId(),
                entity.getEventId(),
                entity.getEventType(),
                entity.getEventPayload(),
                entity.getCorrelationId(),
                entity.getSourceService(),
                entity.getKafkaTopic(),
                entity.getKafkaPartition(),
                entity.getKafkaOffset(),
                entity.getProcessingStatus(),
                entity.getReceivedAt(),
                entity.getProcessedAt(),
                entity.getErrorMessage(),
                entity.getCreatedAt(),
                entity.getUpdatedAt());
    }
}
