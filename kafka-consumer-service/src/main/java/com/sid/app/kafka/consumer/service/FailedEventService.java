package com.sid.app.kafka.consumer.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sid.app.kafka.consumer.dto.KafkaEventMessage;
import com.sid.app.kafka.consumer.entity.EventEntity;
import com.sid.app.kafka.consumer.entity.EventProcessingStatus;
import com.sid.app.kafka.consumer.repository.EventRepository;
import java.time.Instant;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Stores records that arrived in the dead-letter topic as FAILED events, so operators can query
 * them through the REST API. Handles parsable events and garbage (invalid JSON) alike.
 */
@Slf4j
@Service
public class FailedEventService {

    private static final int MAX_ERROR_LENGTH = 2000;
    private static final int MAX_ID_LENGTH = 100;

    private final EventRepository eventRepository;
    private final ObjectMapper objectMapper;

    public FailedEventService(EventRepository eventRepository, ObjectMapper objectMapper) {
        this.eventRepository = eventRepository;
        this.objectMapper = objectMapper;
    }

    /**
     * Where the failed record originally came from and why it failed.
     *
     * @param originalTopic     topic of the first delivery
     * @param originalPartition partition of the first delivery
     * @param originalOffset    offset of the first delivery
     * @param correlationId     correlation id from the Kafka headers, may be null
     * @param errorMessage      reason of the last failure
     * @param deadLetterKey     message key of the dead-letter record
     */
    public record FailureDetails(String originalTopic,
                                 int originalPartition,
                                 long originalOffset,
                                 String correlationId,
                                 String errorMessage,
                                 String deadLetterKey) {
    }

    /**
     * Stores the failed record unless an event with the same id already exists.
     *
     * @param rawValue the dead-letter record value exactly as it was sent
     * @return true when a new FAILED row was written, false when the event was already stored
     */
    @Transactional
    public boolean recordFailure(String rawValue, FailureDetails details) {
        KafkaEventMessage parsed = parse(rawValue);
        String eventId = resolveEventId(parsed, details);

        if (eventRepository.existsByEventId(eventId)) {
            EventEntity existing = eventRepository.findByEventId(eventId)
                    .filter(stored -> stored.getProcessingStatus() == EventProcessingStatus.FAILED)
                    .orElse(null);
            if (existing == null) {
                log.info("Dead-lettered event already stored eventId={}, not overwriting", eventId);
                return false;
            }
            // A replayed event failed again: keep the row, show the latest error and position.
            existing.setErrorMessage(truncate(details.errorMessage(), MAX_ERROR_LENGTH));
            existing.setKafkaTopic(details.originalTopic());
            existing.setKafkaPartition(details.originalPartition());
            existing.setKafkaOffset(details.originalOffset());
            existing.setProcessedAt(Instant.now());
            eventRepository.save(existing);
            log.warn("Updated FAILED event after another failed attempt eventId={} originalTopic={} partition={} offset={} error={}",
                    eventId, details.originalTopic(), details.originalPartition(), details.originalOffset(),
                    details.errorMessage());
            return true;
        }

        Instant now = Instant.now();
        EventEntity entity = EventEntity.builder()
                .eventId(truncate(eventId, MAX_ID_LENGTH))
                .eventType(resolveEventType(parsed))
                .eventPayload(resolvePayload(parsed, rawValue))
                .correlationId(resolveCorrelationId(parsed, details))
                .sourceService(parsed != null ? parsed.sourceService() : null)
                .kafkaTopic(details.originalTopic())
                .kafkaPartition(details.originalPartition())
                .kafkaOffset(details.originalOffset())
                .processingStatus(EventProcessingStatus.FAILED)
                .receivedAt(now)
                .processedAt(now)
                .errorMessage(truncate(details.errorMessage(), MAX_ERROR_LENGTH))
                .build();
        eventRepository.save(entity);

        log.warn("Stored FAILED event eventId={} originalTopic={} partition={} offset={} error={}",
                eventId, details.originalTopic(), details.originalPartition(), details.originalOffset(),
                details.errorMessage());
        return true;
    }

    /** Returns the parsed event, or null when the text is not a valid event envelope. */
    private KafkaEventMessage parse(String rawValue) {
        if (rawValue == null) {
            return null;
        }
        try {
            return objectMapper.readValue(rawValue, KafkaEventMessage.class);
        } catch (Exception e) {
            return null; // garbage is expected here, it is stored as raw text
        }
    }

    /** Events without a readable id get a synthetic, unique id built from their Kafka position. */
    private String resolveEventId(KafkaEventMessage parsed, FailureDetails details) {
        boolean hasId = parsed != null && parsed.eventId() != null && !parsed.eventId().isBlank();
        if (hasId) {
            return parsed.eventId();
        }
        return "INVALID-" + details.originalTopic() + "-" + details.originalPartition()
                + "-" + details.originalOffset();
    }

    private String resolveEventType(KafkaEventMessage parsed) {
        if (parsed == null || parsed.eventType() == null) {
            return "UNKNOWN";
        }
        return truncate(parsed.eventType(), MAX_ID_LENGTH);
    }

    private String resolvePayload(KafkaEventMessage parsed, String rawValue) {
        if (parsed != null && parsed.payload() != null) {
            return parsed.payload().toString();
        }
        return String.valueOf(rawValue);
    }

    private String resolveCorrelationId(KafkaEventMessage parsed, FailureDetails details) {
        if (parsed != null && parsed.correlationId() != null) {
            return parsed.correlationId();
        }
        return details.correlationId();
    }

    private static String truncate(String value, int maxLength) {
        if (value == null || value.length() <= maxLength) {
            return value;
        }
        return value.substring(0, maxLength);
    }
}
