package com.sid.app.kafka.consumer.dto;

import java.time.Instant;
import java.util.Map;

/**
 * Statistics. {@code stored*} values come from PostgreSQL and survive restarts.
 * {@code runtime*} values are in-memory counters of this instance since it started.
 *
 * <p>{@code runtimeConsumed} counts new messages only (first delivery). Re-deliveries are counted separately in
 * {@code runtimeRetryAttemptsInPlace} (same record handled again on the main topic) and
 * {@code runtimeRetryAttemptsRetryTopic} (deliveries from the retry topic).
 */
public record ConsumerStatsResponse(
        long storedTotal,
        long storedProcessed,
        long storedFailed,
        Map<String, Long> storedByEventType,
        Instant lastProcessedAt,
        long runtimeConsumed,
        long runtimeProcessed,
        long runtimeDuplicates,
        long runtimeProcessingFailures,
        long runtimeRoutedToRetryTopic,
        long runtimeRoutedToDeadLetterTopic,
        long runtimeDeadLetterRecorded,
        long runtimeRetryAttemptsInPlace,
        long runtimeRetryAttemptsRetryTopic,
        long runtimeRecoveredAfterRetry) {
}
