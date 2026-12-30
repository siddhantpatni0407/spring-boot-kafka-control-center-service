package com.sid.app.kafka.producer.service;

import com.sid.app.kafka.producer.config.AppKafkaProperties;
import com.sid.app.kafka.producer.dto.ConsumerGroupDtos.GroupDetails;
import com.sid.app.kafka.producer.dto.ConsumerGroupDtos.GroupLag;
import com.sid.app.kafka.producer.dto.ConsumerGroupDtos.GroupSummary;
import com.sid.app.kafka.producer.dto.ConsumerGroupDtos.PartitionLag;
import com.sid.app.kafka.producer.dto.ManagementDtos.ResetOffsetsRequest;
import com.sid.app.kafka.producer.dto.ManagementDtos.ResetOffsetsResult;
import com.sid.app.kafka.producer.dto.ManagementDtos.ResetPartitionResult;
import com.sid.app.kafka.producer.dto.ManagementDtos.ResetPreview;
import com.sid.app.kafka.producer.dto.ManagementDtos.SkipOffsetRequest;
import com.sid.app.kafka.producer.dto.ManagementDtos.ResetStrategy;
import com.sid.app.kafka.producer.exception.OperationNotAllowedException;
import com.sid.app.kafka.producer.exception.ResourceConflictException;
import com.sid.app.kafka.producer.exception.ResourceNotFoundException;
import com.sid.app.kafka.producer.kafka.AdminCalls;
import com.sid.app.kafka.producer.mapper.KafkaAdminMapper;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ConsumerGroupListing;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.ConsumerGroupState;
import org.apache.kafka.common.TopicPartition;
import org.springframework.stereotype.Service;

/**
 * Read only inspection of consumer groups.
 *
 * <p>Lag of a partition = log end offset - committed offset of the group.
 */
@Slf4j
@Service
public class KafkaConsumerGroupAdminService {

    /** Group states in which offsets can be changed. */
    private static final Set<String> INACTIVE_STATES = Set.of("EMPTY", "DEAD");

    private final AdminClient adminClient;
    private final AdminCalls admin;
    private final KafkaAdminMapper mapper;
    private final AppKafkaProperties properties;

    public KafkaConsumerGroupAdminService(AdminClient adminClient,
                                          AdminCalls admin,
                                          KafkaAdminMapper mapper,
                                          AppKafkaProperties properties) {
        this.adminClient = adminClient;
        this.admin = admin;
        this.mapper = mapper;
        this.properties = properties;
    }

    public List<GroupSummary> listGroups() {
        Collection<ConsumerGroupListing> listings =
                admin.await(adminClient.listConsumerGroups().all(), "List consumer groups");

        return listings.stream()
                .map(mapper::toSummary)
                .sorted(Comparator.comparing(GroupSummary::groupId))
                .toList();
    }

    public GroupDetails getGroup(String groupId) {
        ConsumerGroupDescription description = admin.await(
                adminClient.describeConsumerGroups(List.of(groupId)).describedGroups().get(groupId),
                "Describe consumer group " + groupId);

        // Kafka answers DEAD with no members for a group id it has never seen.
        boolean unknownGroup = description.state() == ConsumerGroupState.DEAD && description.members().isEmpty();
        if (unknownGroup) {
            throw new ResourceNotFoundException("Consumer group not found: " + groupId);
        }
        return mapper.toDetails(description);
    }

    /**
     * Compares the group's committed offsets with the end of each partition.
     */
    public GroupLag getLag(String groupId) {
        Map<TopicPartition, OffsetAndMetadata> committedOffsets = admin.await(
                adminClient.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata(),
                "List offsets of group " + groupId);

        if (committedOffsets.isEmpty()) {
            // A known group without commits has no lag information yet; an unknown group is a 404.
            getGroup(groupId);
            return new GroupLag(groupId, 0, List.of());
        }

        Map<TopicPartition, OffsetSpec> latestRequest = new HashMap<>();
        committedOffsets.keySet().forEach(partition -> latestRequest.put(partition, OffsetSpec.latest()));
        Map<TopicPartition, ListOffsetsResultInfo> logEndOffsets =
                admin.await(adminClient.listOffsets(latestRequest).all(), "List latest offsets");

        Comparator<TopicPartition> byTopicThenPartition = Comparator
                .comparing(TopicPartition::topic)
                .thenComparingInt(TopicPartition::partition);

        List<PartitionLag> partitions = committedOffsets.entrySet().stream()
                .sorted(Map.Entry.comparingByKey(byTopicThenPartition))
                .map(entry -> toPartitionLag(entry.getKey(), entry.getValue(), logEndOffsets.get(entry.getKey())))
                .toList();

        long totalLag = partitions.stream().mapToLong(PartitionLag::lag).sum();
        return new GroupLag(groupId, totalLag, partitions);
    }

    /**
     * Deletes an inactive consumer group together with its committed offsets. Disabled unless
     * deletion is enabled by configuration.
     */
    public void deleteGroup(String groupId) {
        if (!properties.admin().deleteEnabled()) {
            throw new OperationNotAllowedException("Deleting consumer groups is disabled. "
                    + "Set KAFKA_ADMIN_DELETE_ENABLED=true (app.kafka.admin.delete-enabled) to enable it.");
        }
        getGroup(groupId); // 404 for an unknown group
        admin.await(adminClient.deleteConsumerGroups(List.of(groupId)).all(), "Delete consumer group " + groupId);
        log.warn("Deleted consumer group groupId={}", groupId);
    }

    /**
     * Moves the committed offsets of an inactive group, for example to replay a topic from the
     * beginning or to skip a backlog. Kafka refuses the change while the group has active members.
     */
    public ResetOffsetsResult resetOffsets(String groupId, ResetOffsetsRequest request) {
        requireInactive(groupId, getGroup(groupId));
        ResetPlan plan = plan(groupId, request);
        admin.await(adminClient.alterConsumerGroupOffsets(groupId, plan.target()).all(),
                "Reset offsets of group " + groupId);
        log.warn("Reset offsets groupId={} topic={} strategy={} partitions={}",
                groupId, request.topic(), request.strategy(), plan.partitions().size());
        return new ResetOffsetsResult(groupId, request.topic(), request.strategy(), plan.partitions());
    }

    /**
     * Calculates what {@link #resetOffsets} would do and changes nothing. Works while the group is
     * active, and reports whether the reset could be applied right now.
     */
    public ResetPreview previewReset(String groupId, ResetOffsetsRequest request) {
        GroupDetails group = getGroup(groupId);
        ResetPlan plan = plan(groupId, request);
        boolean canApply = INACTIVE_STATES.contains(group.state());
        String blockedReason = canApply ? null : inactiveMessage(groupId, group);
        return new ResetPreview(groupId, group.state(), canApply, blockedReason,
                request.topic(), request.strategy(), plan.partitions());
    }

    /**
     * Skips the next message of one partition by moving the committed offset forward by one. Used to
     * get past a poison message that blocks a consumer. The group must have no active members.
     */
    public ResetOffsetsResult skipNext(String groupId, SkipOffsetRequest request) {
        requireInactive(groupId, getGroup(groupId));
        TopicPartition partition = new TopicPartition(request.topic(), request.partition());
        Map<TopicPartition, OffsetAndMetadata> committed = admin.await(
                adminClient.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata(),
                "List offsets of group " + groupId);
        OffsetAndMetadata current = committed.get(partition);
        if (current == null) {
            throw new ResourceConflictException("Group " + groupId + " has no committed offset on " + partition
                    + ", so there is no message to skip.");
        }
        long end = offsets(List.of(partition), OffsetSpec.latest()).get(partition);
        if (current.offset() >= end) {
            throw new ResourceConflictException("Nothing to skip: group " + groupId + " is already at the end of "
                    + partition + " (offset " + current.offset() + ").");
        }
        log.warn("Skipping message groupId={} topic={} partition={} offset={}",
                groupId, request.topic(), request.partition(), current.offset());
        return resetOffsets(groupId, new ResetOffsetsRequest(
                request.topic(), request.partition(), ResetStrategy.OFFSET, current.offset() + 1));
    }

    private void requireInactive(String groupId, GroupDetails group) {
        if (!INACTIVE_STATES.contains(group.state())) {
            throw new ResourceConflictException(inactiveMessage(groupId, group));
        }
    }

    private static String inactiveMessage(String groupId, GroupDetails group) {
        return "Consumer group " + groupId + " is " + group.state()
                + ". Stop its consumers (for example pause or stop the listener in the consumer service) "
                + "and retry once the group is EMPTY.";
    }

    /** The new offsets of a reset, calculated but not applied. */
    private record ResetPlan(Map<TopicPartition, OffsetAndMetadata> target, List<ResetPartitionResult> partitions) {
    }

    private ResetPlan plan(String groupId, ResetOffsetsRequest request) {
        if ((request.strategy() == ResetStrategy.OFFSET || request.strategy() == ResetStrategy.TIMESTAMP)
                && request.value() == null) {
            throw new IllegalArgumentException("value is required for strategy " + request.strategy());
        }

        TopicDescription topic = admin.await(
                adminClient.describeTopics(List.of(request.topic())).allTopicNames(),
                "Describe topic " + request.topic()).get(request.topic());
        List<TopicPartition> partitions = topic.partitions().stream()
                .map(info -> new TopicPartition(request.topic(), info.partition()))
                .filter(tp -> request.partition() == null || tp.partition() == request.partition())
                .toList();
        if (partitions.isEmpty()) {
            throw new ResourceNotFoundException("Partition " + request.partition()
                    + " not found in topic " + request.topic());
        }

        Map<TopicPartition, Long> earliest = offsets(partitions, OffsetSpec.earliest());
        Map<TopicPartition, Long> latest = offsets(partitions, OffsetSpec.latest());
        Map<TopicPartition, Long> byTimestamp = request.strategy() == ResetStrategy.TIMESTAMP
                ? offsets(partitions, OffsetSpec.forTimestamp(request.value()))
                : Map.of();
        Map<TopicPartition, OffsetAndMetadata> previous = admin.await(
                adminClient.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata(),
                "List offsets of group " + groupId);

        Map<TopicPartition, OffsetAndMetadata> target = new HashMap<>();
        for (TopicPartition tp : partitions) {
            long value = switch (request.strategy()) {
                case EARLIEST -> earliest.get(tp);
                case LATEST -> latest.get(tp);
                case OFFSET -> request.value();
                // -1 means no record at or after the timestamp: go to the end of the partition.
                case TIMESTAMP -> byTimestamp.get(tp) < 0 ? latest.get(tp) : byTimestamp.get(tp);
            };
            if (value < earliest.get(tp) || value > latest.get(tp)) {
                throw new IllegalArgumentException("Offset " + value + " is outside the retained range ["
                        + earliest.get(tp) + ", " + latest.get(tp) + "] of " + tp);
            }
            target.put(tp, new OffsetAndMetadata(value));
        }

        List<ResetPartitionResult> results = partitions.stream()
                .sorted(Comparator.comparingInt(TopicPartition::partition))
                .map(tp -> new ResetPartitionResult(
                        tp.partition(),
                        previous.containsKey(tp) ? previous.get(tp).offset() : null,
                        target.get(tp).offset()))
                .toList();
        return new ResetPlan(target, results);
    }
    private Map<TopicPartition, Long> offsets(List<TopicPartition> partitions, OffsetSpec spec) {
        Map<TopicPartition, OffsetSpec> request = new HashMap<>();
        partitions.forEach(tp -> request.put(tp, spec));
        Map<TopicPartition, ListOffsetsResultInfo> result =
                admin.await(adminClient.listOffsets(request).all(), "List offsets");
        Map<TopicPartition, Long> offsets = new HashMap<>();
        result.forEach((tp, info) -> offsets.put(tp, info.offset()));
        return offsets;
    }

    private PartitionLag toPartitionLag(TopicPartition partition,                                        OffsetAndMetadata committed,
                                        ListOffsetsResultInfo logEnd) {
        long currentOffset = committed.offset();
        long logEndOffset = logEnd.offset();
        long lag = Math.max(0, logEndOffset - currentOffset);
        return new PartitionLag(partition.topic(), partition.partition(), currentOffset, logEndOffset, lag);
    }
}
