package com.sid.app.kafka.consumer.kafka;

import com.sid.app.kafka.consumer.constants.KafkaConstants;
import com.sid.app.kafka.consumer.service.FailedEventService;
import com.sid.app.kafka.consumer.service.FailedEventService.FailureDetails;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Reads the dead-letter topic and stores each record as a FAILED event in PostgreSQL.
 * The values are read as plain strings so that garbage that could not be deserialized is stored as is.
 */
@Slf4j
@Component
public class DeadLetterTopicConsumer {

    private final FailedEventService failedEventService;
    private final ConsumerMetrics metrics;

    public DeadLetterTopicConsumer(FailedEventService failedEventService, ConsumerMetrics metrics) {
        this.failedEventService = failedEventService;
        this.metrics = metrics;
    }

    @KafkaListener(
            id = "events-dlt-listener",
            topics = "${app.kafka.topics.dlt}",
            groupId = "${app.kafka.consumer.dlt-group-id}",
            containerFactory = "dltKafkaListenerContainerFactory")
    public void onDeadLetter(ConsumerRecord<String, String> record) {
        Headers headers = record.headers();
        FailureDetails details = new FailureDetails(
                firstString(headers, KafkaConstants.DLT_ORIGINAL_TOPIC, record.topic()),
                (int) firstNumber(headers, KafkaConstants.DLT_ORIGINAL_PARTITION, 4, record.partition()),
                firstNumber(headers, KafkaConstants.DLT_ORIGINAL_OFFSET, 8, record.offset()),
                lastString(headers, KafkaConstants.CORRELATION_ID_HEADER, null),
                cleanErrorMessage(lastString(headers, KafkaConstants.DLT_EXCEPTION_MESSAGE, "unknown error")),
                record.key());
        log.warn("Consumed dead-letter kafka message : originalTopic={} partition={} offset={} error={}",
                details.originalTopic(), details.originalPartition(), details.originalOffset(), details.errorMessage());
        try {
            if (failedEventService.recordFailure(record.value(), details)) {
                metrics.deadLetterRecorded();
            }
        } catch (DataIntegrityViolationException e) {
            log.info("Dead-letter record already stored, skipping: {}", e.getMostSpecificCause().getMessage());
        }
    }

    /** Spring wraps listener errors as "Listener method ... threw exception; <cause>". Keep only the cause. */
    static String cleanErrorMessage(String message) {
        String marker = "threw exception; ";
        int index = message.lastIndexOf(marker);
        return index >= 0 ? message.substring(index + marker.length()) : message;
    }

    /** The first header is the original topic/partition/offset, later hops append further values. */
    private static String firstString(Headers headers, String key, String fallback) {
        for (Header header : headers.headers(key)) {
            if (header.value() != null) {
                return new String(header.value(), StandardCharsets.UTF_8);
            }
        }
        return fallback;
    }

    private static String lastString(Headers headers, String key, String fallback) {
        Header header = headers.lastHeader(key);
        return header == null || header.value() == null ? fallback : new String(header.value(), StandardCharsets.UTF_8);
    }

    private static long firstNumber(Headers headers, String key, int expectedBytes, long fallback) {
        for (Header header : headers.headers(key)) {
            byte[] value = header.value();
            if (value != null && value.length == expectedBytes) {
                ByteBuffer buffer = ByteBuffer.wrap(value);
                return expectedBytes == 4 ? buffer.getInt() : buffer.getLong();
            }
        }
        return fallback;
    }
}
