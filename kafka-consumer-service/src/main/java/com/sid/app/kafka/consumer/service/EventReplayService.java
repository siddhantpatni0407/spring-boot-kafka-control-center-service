package com.sid.app.kafka.consumer.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sid.app.kafka.consumer.config.AppKafkaProperties;
import com.sid.app.kafka.consumer.constants.KafkaConstants;
import com.sid.app.kafka.consumer.dto.BulkReplayResult;
import com.sid.app.kafka.consumer.dto.KafkaEventMessage;
import com.sid.app.kafka.consumer.dto.ReplayResult;
import com.sid.app.kafka.consumer.entity.EventEntity;
import com.sid.app.kafka.consumer.entity.EventProcessingStatus;
import com.sid.app.kafka.consumer.exception.ConflictException;
import com.sid.app.kafka.consumer.exception.EventNotFoundException;
import com.sid.app.kafka.consumer.exception.KafkaUnavailableException;
import com.sid.app.kafka.consumer.repository.EventRepository;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

/**
 * Sends FAILED events back to the main topic so they are processed again, for example after the
 * cause of the failure was fixed.
 *
 * <p>A replayed event keeps its event id. The processing service recognises that the stored event is
 * FAILED and processes it again instead of treating it as a duplicate; on success the stored row
 * becomes PROCESSED, on another failure the row stays FAILED with the new error. The original Kafka
 * key is not stored, so the customer id of the payload is used when there is one (same partitioning
 * as the original order), otherwise the event id.
 */
@Slf4j
@Service
public class EventReplayService {

    /** Upper limit for one bulk replay, to keep a single request small and predictable. */
    public static final int MAX_BULK = 100;

    private static final long SEND_TIMEOUT_MS = 10_000;

    private final EventRepository eventRepository;
    private final ObjectMapper objectMapper;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String topic;

    public EventReplayService(EventRepository eventRepository,
                              ObjectMapper objectMapper,
                              @Qualifier("jsonDeadLetterTemplate") KafkaTemplate<String, Object> kafkaTemplate,
                              AppKafkaProperties properties) {
        this.eventRepository = eventRepository;
        this.objectMapper = objectMapper;
        this.kafkaTemplate = kafkaTemplate;
        this.topic = properties.topics().events();
    }

    /** Replays one FAILED event. */
    public ReplayResult replay(String eventId) {
        EventEntity event = eventRepository.findByEventId(eventId).orElseThrow(() -> new EventNotFoundException(eventId));
        return send(event);
    }

    /**
     * Replays the oldest FAILED events, optionally only one event type. Events that cannot be replayed
     * are reported and skipped; they do not stop the others.
     */
    public BulkReplayResult replayFailed(String eventType, int limit) {
        if (limit < 1 || limit > MAX_BULK) {
            throw new IllegalArgumentException("limit must be between 1 and " + MAX_BULK);
        }
        PageRequest page = PageRequest.of(0, limit, Sort.by(Sort.Direction.ASC, "receivedAt"));
        List<EventEntity> failed = (eventType == null || eventType.isBlank()
                ? eventRepository.findByProcessingStatus(EventProcessingStatus.FAILED, page)
                : eventRepository.findByProcessingStatusAndEventType(EventProcessingStatus.FAILED, eventType.trim(), page))
                .getContent();

        List<ReplayResult> results = new ArrayList<>();
        List<String> errors = new ArrayList<>();
        for (EventEntity event : failed) {
            try {
                results.add(send(event));
            } catch (RuntimeException e) {
                errors.add(event.getEventId() + ": " + e.getMessage());
            }
        }
        log.info("Bulk replay completed : requested={} replayed={} failed={} eventType={}",
                failed.size(), results.size(), errors.size(), eventType);
        return new BulkReplayResult(failed.size(), results.size(), errors.size(), results, errors);
    }

    private ReplayResult send(EventEntity event) {
        String eventId = event.getEventId();
        if (event.getProcessingStatus() != EventProcessingStatus.FAILED) {
            throw new ConflictException("Event " + eventId + " is " + event.getProcessingStatus()
                    + ". Only FAILED events can be replayed.");
        }
        if (eventId.startsWith("INVALID-")) {
            throw new ConflictException("Event " + eventId + " cannot be replayed: the original message was not a readable event.");
        }
        JsonNode payload;
        try {
            payload = objectMapper.readTree(event.getEventPayload());
        } catch (JsonProcessingException e) {
            throw new ConflictException("The stored payload of event " + eventId + " is not valid JSON, so it cannot be replayed.");
        }

        String key = payload != null && payload.hasNonNull("customerId") ? payload.get("customerId").asText() : eventId;
        KafkaEventMessage message = new KafkaEventMessage(eventId, event.getEventType(), Instant.now(),
                event.getCorrelationId(), event.getSourceService(), payload);
        ProducerRecord<String, Object> record = new ProducerRecord<>(topic, null, null, key, message);
        if (event.getCorrelationId() != null) {
            record.headers().add(new RecordHeader(KafkaConstants.CORRELATION_ID_HEADER,
                    event.getCorrelationId().getBytes(StandardCharsets.UTF_8)));
        }
        record.headers().add(new RecordHeader("event-id", eventId.getBytes(StandardCharsets.UTF_8)));
        record.headers().add(new RecordHeader("event-type", event.getEventType().getBytes(StandardCharsets.UTF_8)));
        record.headers().add(new RecordHeader("replayed", "true".getBytes(StandardCharsets.UTF_8)));

        try {
            SendResult<String, Object> sent = kafkaTemplate.send(record).get(SEND_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            ReplayResult result = new ReplayResult(eventId, sent.getRecordMetadata().topic(),
                    sent.getRecordMetadata().partition(), sent.getRecordMetadata().offset(), key);
            log.info("Replayed failed kafka message : eventId={} type={} topic={} partition={} offset={} key={}",
                    eventId, event.getEventType(), result.topic(), result.partition(), result.offset(), key);
            return result;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new KafkaUnavailableException("Replay of event " + eventId + " was interrupted", e);
        } catch (ExecutionException | TimeoutException e) {
            throw new KafkaUnavailableException("Kafka did not accept the replay of event " + eventId + ": "
                    + (e.getCause() != null ? e.getCause().getMessage() : e.getMessage()), e);
        }
    }
}