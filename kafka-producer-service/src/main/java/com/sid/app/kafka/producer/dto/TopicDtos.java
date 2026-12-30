package com.sid.app.kafka.producer.dto;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import java.util.List;
import java.util.Map;

/**
 * Request and response types of the topic management API.
 */
public final class TopicDtos {

    private TopicDtos() {
        // holder for nested records, no instances
    }

    /** Request body of {@code POST /api/kafka/topics}. */
    @Schema(description = "Request to create a Kafka topic")
    public record CreateTopicRequest(

            @Schema(example = "demo_events")
            @NotBlank
            @Size(max = 249)
            @Pattern(regexp = "[A-Za-z0-9._\\-]+", message = "invalid topic name")
            String topicName,

            @Schema(example = "3")
            @Min(1)
            @Max(1000)
            int partitions,

            @Schema(example = "1")
            @Min(1)
            @Max(10)
            short replicationFactor,

            @Schema(description = "Optional topic level configs, e.g. {\"retention.ms\":\"86400000\"}")
            Map<String, String> configs) {
    }

    /** One entry of the topic list. */
    public record TopicSummary(String name, boolean internal) {
    }

    /** Leader, replicas and offsets of one partition. */
    public record PartitionDetails(
            int partition,
            Integer leader,
            List<Integer> replicas,
            List<Integer> inSyncReplicas,
            Long beginningOffset,
            Long endOffset,
            Long messageCount) {
    }

    /** Full description of a topic. */
    public record TopicDetails(
            String name,
            boolean internal,
            String topicId,
            int partitionCount,
            int replicationFactor,
            Map<String, String> configs,
            List<PartitionDetails> partitions) {
    }
}
