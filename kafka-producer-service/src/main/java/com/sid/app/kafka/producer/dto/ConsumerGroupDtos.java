package com.sid.app.kafka.producer.dto;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * Response types of the consumer group and message inspection APIs.
 */
public final class ConsumerGroupDtos {

    private ConsumerGroupDtos() {
        // holder for nested records, no instances
    }

    /** One entry of the consumer group list. */
    public record GroupSummary(String groupId, String state, String type) {
    }

    /** One consumer (member) of a group and the partitions assigned to it. */
    public record MemberDetails(
            String memberId,
            String clientId,
            String host,
            List<String> assignedPartitions) {
    }

    /** State and membership of one consumer group. */
    public record GroupDetails(
            String groupId,
            String state,
            String partitionAssignor,
            String coordinator,
            List<MemberDetails> members) {
    }

    /** Lag of one partition: log end offset minus the group's committed offset. */
    public record PartitionLag(
            String topic,
            int partition,
            long currentOffset,
            long logEndOffset,
            long lag) {
    }

    /** Lag of a whole group. */
    public record GroupLag(String groupId, long totalLag, List<PartitionLag> partitions) {
    }

    /** A record read by the diagnostic consumer. No offsets are committed for it. */
    public record InspectedMessage(
            String topic,
            int partition,
            long offset,
            Instant timestamp,
            String key,
            String value,
            Map<String, String> headers) {
    }

    /** Result of a message inspection call. */
    public record InspectionResult(
            String topic,
            int requestedLimit,
            int returned,
            String note,
            List<InspectedMessage> messages) {
    }
}
