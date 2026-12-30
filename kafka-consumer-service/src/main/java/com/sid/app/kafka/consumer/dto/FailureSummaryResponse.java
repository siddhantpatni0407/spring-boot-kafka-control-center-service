package com.sid.app.kafka.consumer.dto;

import java.time.Instant;
import java.util.List;

/**
 * Failed events grouped by cause, so the most common reasons are visible at a glance.
 *
 * @param totalFailed number of FAILED events that were analysed
 * @param groups      number of different reasons
 * @param items       reasons, most frequent first
 */
public record FailureSummaryResponse(long totalFailed, int groups, List<FailureGroup> items) {

    /**
     * One reason for failure.
     *
     * @param reason        error message with ids and numbers replaced by placeholders so similar errors group together
     * @param count         number of events that failed for this reason
     * @param lastSeen      time of the most recent failure
     * @param sampleEventId id of one event with this reason, to open it
     * @param eventTypes    event types affected
     */
    public record FailureGroup(String reason, long count, Instant lastSeen, String sampleEventId, List<String> eventTypes) {
    }
}