package com.sid.app.kafka.producer.dto;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.util.List;
import java.util.Map;

/**
 * Request and response types of the topic and consumer group management operations
 * (change configs, add partitions, purge, reset offsets).
 */
public final class ManagementDtos {

    private ManagementDtos() {
        // holder for nested records, no instances
    }

    @Schema(description = "Topic configs to change. A blank value removes the override and restores the broker default.")
    public record UpdateTopicConfigRequest(
            @Schema(example = "{\"retention.ms\":\"86400000\",\"max.message.bytes\":\"2097152\"}")
            @NotEmpty @Size(max = 50) Map<@NotBlank String, String> configs) {
    }

    @Schema(description = "Increase the partition count of a topic. Partitions can never be removed.")
    public record IncreasePartitionsRequest(
            @Schema(example = "6")
            @Min(2) @Max(1000) int totalPartitions) {
    }

    /** Low watermark of one partition after its records were deleted. */
    public record PurgedPartition(int partition, long newStartOffset) {
    }

    public record PurgeResult(String topic, List<PurgedPartition> partitions) {
    }

    /** How the new committed offsets are calculated. */
    public enum ResetStrategy {
        /** Oldest retained record. */
        EARLIEST,
        /** End of the partition (skip everything that is waiting). */
        LATEST,
        /** The exact offset given in {@code value}. */
        OFFSET,
        /** First record at or after the epoch millisecond timestamp given in {@code value}. */
        TIMESTAMP
    }

    @Schema(description = "Reset the committed offsets of a consumer group. The group must have no active members.")
    public record ResetOffsetsRequest(
            @NotBlank String topic,
            @Schema(description = "Only this partition. Empty = all partitions of the topic")
            @Min(0) Integer partition,
            @NotNull ResetStrategy strategy,
            @Schema(description = "Offset (strategy OFFSET) or epoch milliseconds (strategy TIMESTAMP)")
            @Min(0) Long value) {
    }

    public record ResetPartitionResult(int partition, Long previousOffset, long newOffset) {
    }

    public record ResetOffsetsResult(
            String groupId,
            String topic,
            ResetStrategy strategy,
            List<ResetPartitionResult> partitions) {
    }

    @Schema(description = "Result of a dry run: what a reset would do and whether it can be applied now.")
    public record ResetPreview(
            String groupId,
            String groupState,
            boolean canApply,
            String blockedReason,
            String topic,
            ResetStrategy strategy,
            List<ResetPartitionResult> partitions) {
    }

    @Schema(description = "Skip the next message of one partition by moving the committed offset forward by one.")
    public record SkipOffsetRequest(
            @NotBlank String topic,
            @NotNull @Min(0) Integer partition) {
    }
}