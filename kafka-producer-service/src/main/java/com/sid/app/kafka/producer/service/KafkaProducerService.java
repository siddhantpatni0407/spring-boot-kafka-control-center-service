package com.sid.app.kafka.producer.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sid.app.kafka.producer.config.AppKafkaProperties;
import com.sid.app.kafka.producer.constants.KafkaConstants;
import com.sid.app.kafka.producer.dto.BulkPublishResponse;
import com.sid.app.kafka.producer.dto.KafkaEvent;
import com.sid.app.kafka.producer.dto.PublishEventRequest;
import com.sid.app.kafka.producer.dto.PublishEventResponse;
import com.sid.app.kafka.producer.dto.PublishMode;
import com.sid.app.kafka.producer.exception.KafkaPublishException;
import com.sid.app.kafka.producer.kafka.KafkaEventFactory;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.MDC;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

/**
 * Publishes event envelopes with {@link KafkaTemplate}.
 *
 * <p>Two publishing styles are demonstrated:
 * <ul>
 *   <li><b>SYNC</b>: blocks on the {@code send} future until the broker acknowledges the record
 *       (acks=all), so the caller receives partition and offset, or an error.</li>
 *   <li><b>ASYNC</b>: returns right away. Success or failure is logged and counted in a callback.</li>
 * </ul>
 *
 * <p>The message key decides the partition (murmur2 hash of the key). Records with the same key
 * always land in the same partition and therefore keep their relative order.
 */
@Slf4j
@Service
public class KafkaProducerService {

    private static final String STATUS_PUBLISHED = "PUBLISHED";
    private static final String STATUS_ACCEPTED = "ACCEPTED";
    private static final ObjectMapper JSON = new ObjectMapper();

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final KafkaEventFactory eventFactory;
    private final AppKafkaProperties properties;
    private final MeterRegistry meterRegistry;

    public KafkaProducerService(KafkaTemplate<String, Object> kafkaTemplate,
                                KafkaEventFactory eventFactory,
                                AppKafkaProperties properties,
                                MeterRegistry meterRegistry) {
        this.kafkaTemplate = kafkaTemplate;
        this.eventFactory = eventFactory;
        this.properties = properties;
        this.meterRegistry = meterRegistry;
    }

    /**
     * Publishes an arbitrary JSON payload wrapped in an event envelope.
     */
    public PublishEventResponse publish(PublishEventRequest request) {
        KafkaEvent<Object> event = eventFactory.create(request.eventType(), request.payload());
        String topic = resolveTopic(request);
        String key = resolveKey(request, event);
        return publishEvent(topic, key, event, request.effectiveMode());
    }

    /**
     * Publishes an already built event.
     *
     * @param topic target topic
     * @param key   message key, decides the partition
     * @param event the envelope to serialize as JSON
     * @param mode  SYNC waits for the broker, ASYNC does not
     */
    public PublishEventResponse publishEvent(String topic, String key, KafkaEvent<?> event, PublishMode mode) {
        ProducerRecord<String, Object> record = buildRecord(topic, key, event);
        if (mode == PublishMode.ASYNC) {
            return publishAsync(record, event);
        }
        return publishSync(record, event);
    }

    /**
     * Publishes many messages. All records are sent first and the acknowledgements are awaited
     * afterwards, which lets the producer batch records ({@code linger.ms}, {@code batch.size})
     * instead of paying one network round trip per message.
     */
    public BulkPublishResponse publishBulk(List<PublishEventRequest> requests) {
        long bulkStartNanos = System.nanoTime();
        log.debug("Bulk publish started : total={}", requests.size());
        List<PendingSend> pendingSends = new ArrayList<>(requests.size());

        // Phase 1: hand every record to the producer without waiting.
        for (PublishEventRequest request : requests) {
            KafkaEvent<Object> event = eventFactory.create(request.eventType(), request.payload());
            ProducerRecord<String, Object> record =
                    buildRecord(resolveTopic(request), resolveKey(request, event), event);
            pendingSends.add(new PendingSend(event, record, send(record), System.nanoTime()));
        }

        // Phase 2: collect the acknowledgements.
        List<PublishEventResponse> results = new ArrayList<>();
        List<String> errors = new ArrayList<>();
        Map<Integer, Long> partitionDistribution = new TreeMap<>();

        for (PendingSend pending : pendingSends) {
            try {
                SendResult<String, Object> result =
                        pending.future().get(properties.publish().syncTimeoutMs(), TimeUnit.MILLISECONDS);
                recordSuccess(pending.record().topic(), pending.startNanos());

                PublishEventResponse response = toResponse(pending.event(), result, PublishMode.SYNC);
                results.add(response);
                log.info("Published message successfully : eventId={} type={} topic={} partition={} offset={} key={} mode=BULK durationMs={}",
                        pending.event().eventId(), pending.event().eventType(), response.topic(), response.partition(),
                        response.offset(), pending.record().key(), elapsedMs(pending.startNanos()));
                partitionDistribution.merge(response.partition(), 1L, Long::sum);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                recordFailure(pending.record().topic(), pending.startNanos());
                errors.add(pending.event().eventId() + ": interrupted");
            } catch (ExecutionException | TimeoutException e) {
                recordFailure(pending.record().topic(), pending.startNanos());
                log.error("Failed to publish message : eventId={} type={} topic={} key={} mode=BULK durationMs={} reason={}",
                        pending.event().eventId(), pending.event().eventType(), pending.record().topic(),
                        pending.record().key(), elapsedMs(pending.startNanos()), rootMessage(e));
                errors.add(pending.event().eventId() + ": " + rootMessage(e));
            }
        }

        // One summary line per request, so a large bulk call is easy to follow in the logs.
        if (errors.isEmpty()) {
            log.info("Bulk publish completed : total={} succeeded={} failed=0 partitions={} durationMs={}",
                    requests.size(), results.size(), partitionDistribution, elapsedMs(bulkStartNanos));
        } else {
            log.warn("Bulk publish completed with failures : total={} succeeded={} failed={} partitions={} durationMs={}",
                    requests.size(), results.size(), errors.size(), partitionDistribution, elapsedMs(bulkStartNanos));
        }
        return new BulkPublishResponse(
                requests.size(), results.size(), errors.size(), partitionDistribution, results, errors);
    }

    /** A record that was handed to the producer and whose acknowledgement is still awaited. */
    private record PendingSend(KafkaEvent<?> event,
                               ProducerRecord<String, Object> record,
                               CompletableFuture<SendResult<String, Object>> future,
                               long startNanos) {
    }

    /** SYNC mode: wait for the broker acknowledgement and return partition and offset. */
    private PublishEventResponse publishSync(ProducerRecord<String, Object> record, KafkaEvent<?> event) {
        long startNanos = System.nanoTime();
        try {
            SendResult<String, Object> result =
                    send(record).get(properties.publish().syncTimeoutMs(), TimeUnit.MILLISECONDS);
            recordSuccess(record.topic(), startNanos);

            PublishEventResponse response = toResponse(event, result, PublishMode.SYNC);
            log.info("Published message successfully : eventId={} type={} topic={} partition={} offset={} key={} mode=SYNC durationMs={}",
                    event.eventId(), event.eventType(), response.topic(), response.partition(),
                    response.offset(), record.key(), elapsedMs(startNanos));
            return response;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            recordFailure(record.topic(), startNanos);
            throw new KafkaPublishException("Publishing was interrupted for eventId=" + event.eventId(), e);
        } catch (ExecutionException | TimeoutException e) {
            recordFailure(record.topic(), startNanos);
            log.error("Failed to publish message : eventId={} type={} topic={} key={} mode=SYNC durationMs={} reason={}",
                    event.eventId(), event.eventType(), record.topic(), record.key(), elapsedMs(startNanos), rootMessage(e));
            throw new KafkaPublishException("Could not publish eventId=" + event.eventId()
                    + " to topic " + record.topic() + ": " + rootMessage(e), e);
        }
    }

    /** ASYNC mode: return immediately, the outcome is handled in a callback. */
    private PublishEventResponse publishAsync(ProducerRecord<String, Object> record, KafkaEvent<?> event) {
        long startNanos = System.nanoTime();
        String correlationId = event.correlationId();

        CompletableFuture<SendResult<String, Object>> future = send(record);

        if (future.isCompletedExceptionally()) {
            // send() failed before anything left the client, for example because the topic is unknown.
            recordFailure(record.topic(), startNanos);
            Throwable cause = future.handle((result, error) -> error).join();
            log.error("Failed to publish message : eventId={} type={} topic={} key={} mode=ASYNC durationMs={} reason={} (rejected before sending)",
                    event.eventId(), event.eventType(), record.topic(), record.key(), elapsedMs(startNanos), rootMessage(cause));
            throw new KafkaPublishException("Could not publish eventId=" + event.eventId()
                    + " to topic " + record.topic() + ": " + rootMessage(cause), cause);
        }

        future.whenComplete((result, error) -> {
            // This callback runs on the Kafka producer I/O thread, which has no MDC of the HTTP request.
            MDC.put(KafkaConstants.MDC_CORRELATION_ID, correlationId);
            try {
                if (error == null) {
                    recordSuccess(record.topic(), startNanos);
                    RecordMetadata metadata = result.getRecordMetadata();
                    log.info("Published message successfully : eventId={} type={} topic={} partition={} offset={} key={} mode=ASYNC durationMs={}",
                            event.eventId(), event.eventType(), metadata.topic(), metadata.partition(),
                            metadata.offset(), record.key(), elapsedMs(startNanos));
                } else {
                    recordFailure(record.topic(), startNanos);
                    log.error("Failed to publish message : eventId={} type={} topic={} key={} mode=ASYNC durationMs={} reason={}",
                            event.eventId(), event.eventType(), record.topic(), record.key(), elapsedMs(startNanos), rootMessage(error));
                }
            } finally {
                MDC.remove(KafkaConstants.MDC_CORRELATION_ID);
            }
        });

        return new PublishEventResponse(event.eventId(), event.correlationId(), event.eventType(),
                record.topic(), record.key(), null, null, Instant.now(), PublishMode.ASYNC, STATUS_ACCEPTED);
    }

    /**
     * {@link KafkaTemplate#send(ProducerRecord)} throws synchronously when the client cannot even
     * queue the record (metadata timeout, serialization error). Converting that into a failed
     * future gives the callers a single error path.
     */
    private CompletableFuture<SendResult<String, Object>> send(ProducerRecord<String, Object> record) {
        try {
            return kafkaTemplate.send(record);
        } catch (org.springframework.kafka.KafkaException | org.apache.kafka.common.KafkaException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    /** Builds the Kafka record: key, JSON value and the four metadata headers. */
    private ProducerRecord<String, Object> buildRecord(String topic, String key, KafkaEvent<?> event) {
        // partition and timestamp are null: Kafka chooses the partition from the key
        ProducerRecord<String, Object> record = new ProducerRecord<>(topic, null, null, key, event);
        // The payload is logged as compact JSON, so it can be searched in Kibana.
        log.info("Publishing message : eventId={} type={} topic={} key={} correlationId={} payload={}",
                event.eventId(), event.eventType(), topic, key, event.correlationId(), payloadJson(event));

        record.headers()
                .add(new RecordHeader(KafkaConstants.CORRELATION_ID_HEADER, utf8(event.correlationId())))
                .add(new RecordHeader(KafkaConstants.EVENT_ID_HEADER, utf8(event.eventId())))
                .add(new RecordHeader(KafkaConstants.EVENT_TYPE_HEADER, utf8(event.eventType())))
                .add(new RecordHeader(KafkaConstants.SOURCE_SERVICE_HEADER, utf8(event.sourceService())));
        return record;
    }

    private PublishEventResponse toResponse(KafkaEvent<?> event,
                                            SendResult<String, Object> result,
                                            PublishMode mode) {
        RecordMetadata metadata = result.getRecordMetadata();
        return new PublishEventResponse(
                event.eventId(),
                event.correlationId(),
                event.eventType(),
                metadata.topic(),
                result.getProducerRecord().key(),
                metadata.partition(),
                metadata.offset(),
                Instant.ofEpochMilli(metadata.timestamp()),
                mode,
                STATUS_PUBLISHED);
    }

    private String resolveTopic(PublishEventRequest request) {
        boolean noTopic = request.topic() == null || request.topic().isBlank();
        return noTopic ? properties.topics().events() : request.topic();
    }

    private String resolveKey(PublishEventRequest request, KafkaEvent<?> event) {
        boolean noKey = request.key() == null || request.key().isBlank();
        return noKey ? event.eventId() : request.key();
    }

    /** Milliseconds since {@code startNanos}, for log lines. */
    private static long elapsedMs(long startNanos) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
    }

    private void recordSuccess(String topic, long startNanos) {
        meterRegistry.counter("demo.events.published", "result", "success", "topic", topic).increment();
        timer("success", topic).record(System.nanoTime() - startNanos, TimeUnit.NANOSECONDS);
    }

    private void recordFailure(String topic, long startNanos) {
        meterRegistry.counter("demo.events.published", "result", "failure", "topic", topic).increment();
        timer("failure", topic).record(System.nanoTime() - startNanos, TimeUnit.NANOSECONDS);
    }

    private Timer timer(String result, String topic) {
        return Timer.builder("demo.events.publish.duration")
                .description("Time from send() until the broker acknowledged or failed the record")
                .tag("result", result)
                .tag("topic", topic)
                .register(meterRegistry);
    }

    /** Payload as compact JSON text. Works for JsonNode payloads and for typed records such as OrderCreatedEvent. */
    private static String payloadJson(KafkaEvent<?> event) {
        try {
            return JSON.writeValueAsString(event.payload());
        } catch (JsonProcessingException e) {
            return String.valueOf(event.payload());
        }
    }

    private static byte[] utf8(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    /** Returns "ExceptionClass: message" of the innermost cause, which is the useful part. */
    private static String rootMessage(Throwable throwable) {
        Throwable root = throwable;
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        return root.getClass().getSimpleName() + ": " + root.getMessage();
    }
}
