package com.sid.app.kafka.producer.dto;

import java.util.List;
import java.util.Map;

/**
 * Outcome of a bulk publish. {@code partitionDistribution} counts successfully published records
 * per partition to make key based partitioning visible.
 */
public record BulkPublishResponse(
        int total,
        int succeeded,
        int failed,
        Map<Integer, Long> partitionDistribution,
        List<PublishEventResponse> results,
        List<String> errors) {
}
