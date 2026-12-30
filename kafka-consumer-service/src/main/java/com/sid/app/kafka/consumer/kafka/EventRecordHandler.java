package com.sid.app.kafka.consumer.kafka;

import com.sid.app.kafka.consumer.config.AppKafkaProperties;
import com.sid.app.kafka.consumer.constants.KafkaConstants;
import com.sid.app.kafka.consumer.dto.KafkaEventMessage;
import com.sid.app.kafka.consumer.dto.ProcessingResult;
import com.sid.app.kafka.consumer.dto.RecordContext;
import com.sid.app.kafka.consumer.exception.InvalidEventException;
import com.sid.app.kafka.consumer.repository.EventRepository;
import com.sid.app.kafka.consumer.service.EventProcessingService;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.MDC;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Component;

/**
 * Shared handling of one consumed record for the single, batch and retry listeners: correlation
 * id in the MDC, metrics, processing and duplicate detection.
 *
 * <p>Exceptions are rethrown on purpose. The listener container's error handler decides about
 * retry and dead-lettering; swallowing them here would silently lose messages.
 */
@Slf4j
@Component
public class EventRecordHandler {

    private final EventProcessingService processingService;
    private final EventRepository eventRepository;
    private final ConsumerMetrics metrics;
    private final String retryTopic;

    public EventRecordHandler(EventProcessingService processingService,
                              EventRepository eventRepository,
                              ConsumerMetrics metrics,
                              AppKafkaProperties properties) {
        this.processingService = processingService;
        this.eventRepository = eventRepository;
        this.metrics = metrics;
        this.retryTopic = properties.topics().retry();
    }

    /**
     * Which delivery of a message this is. Needed so metrics can separate new messages from retries.
     *
     * @return {@code null} for a first delivery on the main topic, otherwise the retry stage name
     */
    private String retryStage(ConsumerRecord<?, ?> record) {
        if (retryTopic.equals(record.topic())) {
            return ConsumerMetrics.STAGE_RETRY_TOPIC;
        }
        return deliveryAttempt(record) > 1 ? ConsumerMetrics.STAGE_IN_PLACE : null;
    }

    /**
     * Number of the current delivery of this record (1 = first). Spring adds the header when
     * {@code setDeliveryAttemptHeader(true)} is set on the container factory; without it the value is 1.
     */
    private static int deliveryAttempt(ConsumerRecord<?, ?> record) {
        Header header = record.headers().lastHeader(KafkaHeaders.DELIVERY_ATTEMPT);
        boolean present = header != null && header.value() != null && header.value().length == Integer.BYTES;
        return present ? ByteBuffer.wrap(header.value()).getInt() : 1;
    }

    /** Payload as compact JSON text, for example {"orderId":"ORD-1","amount":10.5}. */
    private static String payloadJson(KafkaEventMessage message) {
        return message.payload() == null ? "null" : message.payload().toString();
    }

    /** Innermost cause as "ExceptionClass: message", the part that explains a failure. */
    private static String rootCause(Throwable throwable) {
        Throwable root = throwable;
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        return root.getClass().getSimpleName() + ": " + root.getMessage();
    }

    /**
     * Processes one record.
     *
     * @throws RuntimeException when processing fails; the container's error handler takes over
     */
    public ProcessingResult handle(ConsumerRecord<String, KafkaEventMessage> record) {
        KafkaEventMessage message = record.value();
        if (message == null) {
            log.warn("Received unreadable kafka message : topic={} partition={} offset={} key={} (value could not be deserialized)",
                    record.topic(), record.partition(), record.offset(), record.key());
            throw new InvalidEventException("Record has no readable value: topic=" + record.topic()
                    + " partition=" + record.partition() + " offset=" + record.offset());
        }

        // The correlation id appears in every log line written while this record is processed.
        MDC.put(KafkaConstants.MDC_CORRELATION_ID, correlationId(record, message));
        long startNanos = System.nanoTime();
        // New messages and retries are counted separately, so one failing message does not look like many.
        String retryStage = retryStage(record);
        if (retryStage == null) {
            metrics.consumed(record.topic());
        } else {
            metrics.retryAttempt(retryStage);
        }

        try {
            // stage "new" = first delivery; in_place and retry_topic are re-deliveries after a failure.
            // The payload is logged as compact JSON (it is a JsonNode), so it can be searched in Kibana.
            log.info("Consumed kafka message : eventId={} type={} key={} topic={} partition={} offset={} attempt={} stage={} correlationId={} source={} payload={}",
                    message.eventId(), message.eventType(), record.key(), record.topic(), record.partition(),
                    record.offset(), deliveryAttempt(record), retryStage == null ? "new" : retryStage,
                    message.correlationId(), message.sourceService(), payloadJson(message));

            ProcessingResult result = process(record, message);

            String outcome = result.name().toLowerCase(Locale.ROOT);
            metrics.processed(outcome);
            if (retryStage != null && result == ProcessingResult.PROCESSED) {
                metrics.recoveredAfterRetry();
            }
            metrics.recordDuration(outcome, System.nanoTime() - startNanos);
            if (retryStage != null && result == ProcessingResult.PROCESSED) {
                log.info("Recovered kafka message after retry : eventId={} topic={} partition={} offset={} attempt={} stage={}",
                        message.eventId(), record.topic(), record.partition(), record.offset(), deliveryAttempt(record), retryStage);
            }
            log.debug("Handled kafka message : eventId={} result={} durationMs={}", message.eventId(), outcome,
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));
            return result;
        } catch (RuntimeException e) {
            metrics.processingFailure(record.topic());
            metrics.recordDuration("failure", System.nanoTime() - startNanos);
            // One WARN line per failed attempt. The stack trace is DEBUG only: the error handler retries
            // and finally dead-letters the record, so a trace per attempt would flood the log.
            log.warn("Failed to process kafka message : eventId={} type={} topic={} partition={} offset={} attempt={} stage={} durationMs={} reason={}",
                    message.eventId(), message.eventType(), record.topic(), record.partition(), record.offset(),
                    deliveryAttempt(record), retryStage == null ? "new" : retryStage,
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos), rootCause(e));
            log.debug("Stack trace of failed kafka message : eventId={}", message.eventId(), e);
            throw e;
        } finally {
            MDC.remove(KafkaConstants.MDC_CORRELATION_ID);
        }
    }

    private ProcessingResult process(ConsumerRecord<String, KafkaEventMessage> record, KafkaEventMessage message) {
        try {
            return processingService.process(message, RecordContext.from(record));
        } catch (DataIntegrityViolationException e) {
            // Two deliveries of the same event raced past the existence check and the unique
            // constraint rejected the second insert. That is a duplicate, not a failure.
            boolean alreadyStored = message.eventId() != null && eventRepository.existsByEventId(message.eventId());
            if (alreadyStored) {
                log.info("Skipped duplicate kafka message : eventId={} (rejected by the unique constraint)", message.eventId());
                return ProcessingResult.DUPLICATE;
            }
            throw e; // a different integrity problem, for example a duplicate order id
        }
    }

    /** Prefers the Kafka header, falls back to the id inside the event. */
    private static String correlationId(ConsumerRecord<?, ?> record, KafkaEventMessage message) {
        Header header = record.headers().lastHeader(KafkaConstants.CORRELATION_ID_HEADER);
        if (header != null && header.value() != null) {
            return new String(header.value(), StandardCharsets.UTF_8);
        }
        return message.correlationId() == null ? "" : message.correlationId();
    }
}
