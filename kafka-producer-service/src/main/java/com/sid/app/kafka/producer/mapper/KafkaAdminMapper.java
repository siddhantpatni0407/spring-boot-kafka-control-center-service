package com.sid.app.kafka.producer.mapper;

import com.sid.app.kafka.producer.dto.ConsumerGroupDtos.GroupDetails;
import com.sid.app.kafka.producer.dto.ConsumerGroupDtos.GroupSummary;
import com.sid.app.kafka.producer.dto.ConsumerGroupDtos.MemberDetails;
import com.sid.app.kafka.producer.dto.TopicDtos.PartitionDetails;
import com.sid.app.kafka.producer.dto.TopicDtos.TopicDetails;
import com.sid.app.kafka.producer.dto.TopicDtos.TopicSummary;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ConsumerGroupListing;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.admin.TopicListing;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.springframework.stereotype.Component;

/**
 * Converts Kafka AdminClient types to API DTOs, so the REST layer does not expose Kafka classes.
 */
@Component
public class KafkaAdminMapper {

    public TopicSummary toSummary(TopicListing listing) {
        return new TopicSummary(listing.name(), listing.isInternal());
    }

    /**
     * @param offsetRanges per partition: {earliest offset, latest offset}
     */
    public TopicDetails toDetails(TopicDescription description,
                                  Map<String, String> configs,
                                  Map<Integer, long[]> offsetRanges) {
        List<PartitionDetails> partitions = toPartitions(description, offsetRanges);

        int replicationFactor = description.partitions().isEmpty()
                ? 0
                : description.partitions().get(0).replicas().size();
        String topicId = description.topicId() == null ? null : description.topicId().toString();

        return new TopicDetails(
                description.name(),
                description.isInternal(),
                topicId,
                description.partitions().size(),
                replicationFactor,
                configs,
                partitions);
    }

    public List<PartitionDetails> toPartitions(TopicDescription description, Map<Integer, long[]> offsetRanges) {
        return description.partitions().stream()
                .sorted(Comparator.comparingInt(TopicPartitionInfo::partition))
                .map(partition -> toPartition(partition, offsetRanges.get(partition.partition())))
                .toList();
    }

    private PartitionDetails toPartition(TopicPartitionInfo partition, long[] offsetRange) {
        Integer leaderId = partition.leader() == null ? null : partition.leader().id();
        Long earliest = offsetRange == null ? null : offsetRange[0];
        Long latest = offsetRange == null ? null : offsetRange[1];
        Long messageCount = offsetRange == null ? null : offsetRange[1] - offsetRange[0];

        return new PartitionDetails(
                partition.partition(),
                leaderId,
                partition.replicas().stream().map(Node::id).toList(),
                partition.isr().stream().map(Node::id).toList(),
                earliest,
                latest,
                messageCount);
    }

    public GroupSummary toSummary(ConsumerGroupListing listing) {
        return new GroupSummary(
                listing.groupId(),
                listing.state().map(Enum::name).orElse("UNKNOWN"),
                listing.type().map(Enum::name).orElse("UNKNOWN"));
    }

    public GroupDetails toDetails(ConsumerGroupDescription description) {
        List<MemberDetails> members = description.members().stream()
                .map(this::toMember)
                .toList();

        String coordinator = description.coordinator() == null
                ? null
                : description.coordinator().host() + ":" + description.coordinator().port();

        return new GroupDetails(
                description.groupId(),
                description.state().name(),
                description.partitionAssignor(),
                coordinator,
                members);
    }

    private MemberDetails toMember(MemberDescription member) {
        Comparator<TopicPartition> byTopicThenPartition = Comparator
                .comparing(TopicPartition::topic)
                .thenComparingInt(TopicPartition::partition);

        List<String> assignedPartitions = member.assignment().topicPartitions().stream()
                .sorted(byTopicThenPartition)
                .map(topicPartition -> topicPartition.topic() + "-" + topicPartition.partition())
                .toList();

        return new MemberDetails(member.consumerId(), member.clientId(), member.host(), assignedPartitions);
    }
}
