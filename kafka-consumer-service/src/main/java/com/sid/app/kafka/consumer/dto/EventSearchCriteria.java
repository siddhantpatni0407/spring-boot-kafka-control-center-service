package com.sid.app.kafka.consumer.dto;

import com.sid.app.kafka.consumer.entity.EventProcessingStatus;
import java.time.Instant;

/**
 * Optional filters of the event search. A {@code null} field means "do not filter by this".
 *
 * @param eventType     exact event type, for example ORDER_CREATED
 * @param status        PROCESSED or FAILED
 * @param correlationId exact correlation id
 * @param topic         Kafka topic the event was read from
 * @param partition     Kafka partition
 * @param from          received at or after this instant
 * @param to            received before this instant
 * @param text          case insensitive text contained in the event id or in the payload
 */
public record EventSearchCriteria(
        String eventType,
        EventProcessingStatus status,
        String correlationId,
        String topic,
        Integer partition,
        Instant from,
        Instant to,
        String text) {
}
