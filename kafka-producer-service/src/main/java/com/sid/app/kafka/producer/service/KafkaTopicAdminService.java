package com.sid.app.kafka.producer.service;

import com.sid.app.kafka.producer.config.AppKafkaProperties;
import com.sid.app.kafka.producer.dto.ManagementDtos.PurgeResult;
import com.sid.app.kafka.producer.dto.ManagementDtos.PurgedPartition;
import com.sid.app.kafka.producer.dto.TopicDtos.CreateTopicRequest;
import com.sid.app.kafka.producer.dto.TopicDtos.PartitionDetails;
import com.sid.app.kafka.producer.dto.TopicDtos.TopicDetails;
import com.sid.app.kafka.producer.dto.TopicDtos.TopicSummary;
import com.sid.app.kafka.producer.exception.OperationNotAllowedException;
import com.sid.app.kafka.producer.exception.ResourceNotFoundException;
import com.sid.app.kafka.producer.kafka.AdminCalls;
import com.sid.app.kafka.producer.mapper.KafkaAdminMapper;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.DeletedRecords;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.admin.TopicListing;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.springframework.stereotype.Service;

/**
 * Topic management through the Kafka {@link AdminClient}. Every call goes to the real broker.
 *
 * <p>Deleting topics is disabled unless {@code app.kafka.admin.delete-enabled=true}.
 */
@Slf4j
@Service
public class KafkaTopicAdminService {

    private final AdminClient adminClient;
    private final AdminCalls admin;
    private final KafkaAdminMapper mapper;
    private final AppKafkaProperties properties;

    public KafkaTopicAdminService(AdminClient adminClient,
                                  AdminCalls admin,
                                  KafkaAdminMapper mapper,
                                  AppKafkaProperties properties) {
        this.adminClient = adminClient;
        this.admin = admin;
        this.mapper = mapper;
        this.properties = properties;
    }

    /** Creates a topic and returns its details as reported by the broker. */
    public TopicDetails createTopic(CreateTopicRequest request) {
        NewTopic newTopic = new NewTopic(request.topicName(), request.partitions(), request.replicationFactor());
        if (request.configs() != null && !request.configs().isEmpty()) {
            newTopic.configs(request.configs());
        }

        admin.await(adminClient.createTopics(List.of(newTopic)).all(), "Create topic " + request.topicName());
        log.info("Created topic name={} partitions={} replicationFactor={}",
                request.topicName(), request.partitions(), request.replicationFactor());

        return getTopic(request.topicName());
    }

    /** Lists all topics including internal ones such as __consumer_offsets. */
    public List<TopicSummary> listTopics() {
        Collection<TopicListing> listings = admin.await(
                adminClient.listTopics(new ListTopicsOptions().listInternal(true)).listings(),
                "List topics");

        return listings.stream()
                .map(mapper::toSummary)
                .sorted(Comparator.comparing(TopicSummary::name))
                .toList();
    }

    /** Returns partitions, offsets and the topic level configuration. */
    public TopicDetails getTopic(String topicName) {
        TopicDescription description = describe(topicName);

        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topicName);
        Map<ConfigResource, Config> configs = admin.await(
                adminClient.describeConfigs(List.of(resource)).all(),
                "Describe configs of " + topicName);

        Map<String, String> topicConfigs = new TreeMap<>();
        configs.values().forEach(config ->
                config.entries().forEach(entry -> topicConfigs.put(entry.name(), entry.value())));

        return mapper.toDetails(description, topicConfigs, offsetRanges(description));
    }

    public List<PartitionDetails> getPartitions(String topicName) {
        TopicDescription description = describe(topicName);
        return mapper.toPartitions(description, offsetRanges(description));
    }

    /**
     * Deletes a topic. Refused unless deletion is enabled by configuration, because deleting a
     * topic destroys all of its messages.
     */
    public void deleteTopic(String topicName) {
        if (!properties.admin().deleteEnabled()) {
            throw new OperationNotAllowedException("Topic deletion is disabled. "
                    + "Set KAFKA_ADMIN_DELETE_ENABLED=true (app.kafka.admin.delete-enabled) to enable it.");
        }
        describe(topicName); // fails with 404 when the topic does not exist
        admin.await(adminClient.deleteTopics(List.of(topicName)).all(), "Delete topic " + topicName);
        log.warn("Deleted topic name={}", topicName);
    }

    /**
     * Changes topic level configs. A blank value removes the override so the broker default applies again.
     * Internal topics are protected.
     */
    public TopicDetails updateConfigs(String topicName, Map<String, String> changes) {
        requireUserTopic(describe(topicName));
        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topicName);
        List<AlterConfigOp> operations = changes.entrySet().stream()
                .map(change -> {
                    String value = change.getValue();
                    boolean reset = value == null || value.isBlank();
                    ConfigEntry entry = new ConfigEntry(change.getKey().trim(), reset ? null : value.trim());
                    return new AlterConfigOp(entry, reset ? AlterConfigOp.OpType.DELETE : AlterConfigOp.OpType.SET);
                })
                .toList();
        admin.await(adminClient.incrementalAlterConfigs(Map.of(resource, operations)).all(),
                "Update configs of " + topicName);
        log.info("Updated topic configs name={} keys={}", topicName, changes.keySet());
        return getTopic(topicName);
    }

    /**
     * Raises the partition count. Kafka cannot remove partitions. Note that keyed messages map to
     * different partitions afterwards.
     */
    public TopicDetails increasePartitions(String topicName, int totalPartitions) {
        TopicDescription description = describe(topicName);
        requireUserTopic(description);
        int current = description.partitions().size();
        if (totalPartitions <= current) {
            throw new IllegalArgumentException("Topic " + topicName + " already has " + current
                    + " partitions. The partition count can only be increased.");
        }
        admin.await(adminClient.createPartitions(Map.of(topicName, NewPartitions.increaseTo(totalPartitions))).all(),
                "Increase partitions of " + topicName);
        log.info("Increased partitions name={} from={} to={}", topicName, current, totalPartitions);
        return getTopic(topicName);
    }

    /**
     * Deletes records without deleting the topic. Without arguments every partition is emptied up to
     * its end offset. With {@code partition} (and optionally {@code beforeOffset}) only that partition
     * is trimmed. Disabled together with topic deletion because it destroys data.
     */
    public PurgeResult purge(String topicName, Integer partition, Long beforeOffset) {
        if (!properties.admin().deleteEnabled()) {
            throw new OperationNotAllowedException("Purging messages is disabled. "
                    + "Set KAFKA_ADMIN_DELETE_ENABLED=true (app.kafka.admin.delete-enabled) to enable it.");
        }
        if (beforeOffset != null && partition == null) {
            throw new IllegalArgumentException("beforeOffset requires a partition");
        }
        TopicDescription description = describe(topicName);
        requireUserTopic(description);
        Map<Integer, long[]> ranges = offsetRanges(description);
        if (partition != null && !ranges.containsKey(partition)) {
            throw new ResourceNotFoundException("Partition " + partition + " not found in topic " + topicName);
        }

        Map<TopicPartition, RecordsToDelete> request = new HashMap<>();
        ranges.forEach((number, range) -> {
            if (partition != null && partition != number.intValue()) {
                return;
            }
            long target = beforeOffset != null ? beforeOffset : range[1];
            if (target < range[0] || target > range[1]) {
                throw new IllegalArgumentException("beforeOffset " + target + " is outside the retained range ["
                        + range[0] + ", " + range[1] + "] of partition " + number);
            }
            request.put(new TopicPartition(topicName, number), RecordsToDelete.beforeOffset(target));
        });

        List<PurgedPartition> purged = new ArrayList<>();
        adminClient.deleteRecords(request).lowWatermarks().forEach((topicPartition, future) -> {
            DeletedRecords deleted = admin.await(future, "Purge " + topicPartition);
            purged.add(new PurgedPartition(topicPartition.partition(), deleted.lowWatermark()));
        });
        purged.sort(Comparator.comparingInt(PurgedPartition::partition));
        log.warn("Purged records topic={} partition={} beforeOffset={}", topicName, partition, beforeOffset);
        return new PurgeResult(topicName, purged);
    }

    private void requireUserTopic(TopicDescription description) {
        if (description.isInternal()) {
            throw new IllegalArgumentException("Internal topic " + description.name() + " cannot be modified");
        }
    }

    private TopicDescription describe(String topicName) {        Map<String, TopicDescription> descriptions = admin.await(
                adminClient.describeTopics(List.of(topicName)).allTopicNames(),
                "Describe topic " + topicName);

        TopicDescription description = descriptions.get(topicName);
        if (description == null) {
            throw new ResourceNotFoundException("Topic not found: " + topicName);
        }
        return description;
    }

    /**
     * Earliest and latest offset of each partition. latest - earliest is the number of records the
     * partition currently retains.
     *
     * @return partition number to {earliest, latest}
     */
    private Map<Integer, long[]> offsetRanges(TopicDescription description) {
        Map<TopicPartition, OffsetSpec> earliestRequest = new TreeMap<>(
                Comparator.comparingInt(TopicPartition::partition));
        Map<TopicPartition, OffsetSpec> latestRequest = new TreeMap<>(
                Comparator.comparingInt(TopicPartition::partition));

        description.partitions().forEach(partition -> {
            TopicPartition topicPartition = new TopicPartition(description.name(), partition.partition());
            earliestRequest.put(topicPartition, OffsetSpec.earliest());
            latestRequest.put(topicPartition, OffsetSpec.latest());
        });

        Map<TopicPartition, ListOffsetsResultInfo> earliest =
                admin.await(adminClient.listOffsets(earliestRequest).all(), "List earliest offsets");
        Map<TopicPartition, ListOffsetsResultInfo> latest =
                admin.await(adminClient.listOffsets(latestRequest).all(), "List latest offsets");

        Map<Integer, long[]> ranges = new TreeMap<>();
        earliest.forEach((topicPartition, info) ->
                ranges.put(topicPartition.partition(), new long[]{info.offset(), latest.get(topicPartition).offset()}));
        return ranges;
    }
}
