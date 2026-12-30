package com.sid.app.kafka.producer.service;

import com.sid.app.kafka.producer.config.AppKafkaProperties;
import com.sid.app.kafka.producer.dto.ConsumerGroupDtos.InspectedMessage;
import com.sid.app.kafka.producer.dto.ConsumerGroupDtos.InspectionResult;
import com.sid.app.kafka.producer.exception.KafkaAdminException;
import com.sid.app.kafka.producer.exception.ResourceNotFoundException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Service;

/**
 * Diagnostic message reader.
 *
 * <p>Kafka is a log, not a query engine. This service opens a short lived {@link KafkaConsumer}
 * that uses {@code assign()} + {@code seek()} instead of {@code subscribe()}. It has <b>no
 * group.id</b> and auto commit is off, so it never joins or rebalances a consumer group and never
 * commits offsets. The application's consumer group is therefore not affected.
 *
 * <p>Limits: only records still retained by the broker can be read (retention.ms /
 * retention.bytes). An offset below the earliest retained offset is moved up to it. Values are
 * returned as text.
 */
@Slf4j
@Service
public class KafkaMessageInspectionService {

    /** Values longer than this are cut so one huge message cannot blow up the response. */
    private static final int MAX_VALUE_CHARS = 16_384;

    private static final Duration POLL_TIMEOUT = Duration.ofMillis(300);

    private final KafkaAdmin kafkaAdmin;
    private final AppKafkaProperties properties;

    public KafkaMessageInspectionService(KafkaAdmin kafkaAdmin, AppKafkaProperties properties) {
        this.kafkaAdmin = kafkaAdmin;
        this.properties = properties;
    }

    /**
     * Reads messages of a topic without touching any consumer group.
     *
     * @param topic     topic to read
     * @param partition optional partition; all partitions when null
     * @param offset    optional start offset (requires a partition); the latest {@code limit}
     *                  records when null
     * @param limit     maximum number of messages to return
     */
    public InspectionResult inspect(String topic, Integer partition, Long offset, int limit) {
        validateParameters(partition, offset, limit);

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProperties(limit))) {
            List<TopicPartition> targets = resolvePartitions(consumer, topic, partition);

            // With several partitions every partition contributes its share of the requested limit.
            int perPartitionLimit = partition != null
                    ? limit
                    : Math.max(1, (int) Math.ceil((double) limit / targets.size()));

            Map<TopicPartition, Long> earliestOffsets = consumer.beginningOffsets(targets);
            Map<TopicPartition, Long> latestOffsets = consumer.endOffsets(targets);

            List<InspectedMessage> messages = new ArrayList<>();
            for (TopicPartition target : targets) {
                long earliest = earliestOffsets.get(target);
                long latest = latestOffsets.get(target);

                // Explicit offset: never go below the retained range.
                // No offset: start so that the newest perPartitionLimit records are read.
                long startOffset = offset != null
                        ? Math.max(offset, earliest)
                        : Math.max(earliest, latest - perPartitionLimit);

                messages.addAll(readPartition(consumer, target, startOffset, latest, perPartitionLimit));
            }

            messages.sort(Comparator.comparing(InspectedMessage::timestamp)
                    .thenComparingInt(InspectedMessage::partition)
                    .thenComparingLong(InspectedMessage::offset));
            List<InspectedMessage> limited = messages.size() > limit ? messages.subList(0, limit) : messages;

            log.info("Inspected topic={} partition={} offset={} limit={} returned={}",
                    topic, partition, offset, limit, limited.size());

            return new InspectionResult(topic, limit, limited.size(),
                    "Read with a group-less diagnostic consumer; no offsets were committed. "
                            + "Only records within the topic retention window can be read.",
                    List.copyOf(limited));
        } catch (KafkaException e) {
            throw new KafkaAdminException("Message inspection failed: " + e.getMessage(), e);
        }
    }

    private void validateParameters(Integer partition, Long offset, int limit) {
        int maxLimit = properties.admin().inspectMaxLimit();
        if (limit < 1 || limit > maxLimit) {
            throw new IllegalArgumentException("limit must be between 1 and " + maxLimit);
        }
        if (offset != null && partition == null) {
            throw new IllegalArgumentException("offset requires the partition parameter");
        }
        if (offset != null && offset < 0) {
            throw new IllegalArgumentException("offset must not be negative");
        }
    }

    /** Finds the partitions to read, or fails with 404 when the topic or partition does not exist. */
    private List<TopicPartition> resolvePartitions(KafkaConsumer<String, String> consumer,
                                                   String topic,
                                                   Integer partition) {
        List<PartitionInfo> partitionInfos = consumer.partitionsFor(topic);
        if (partitionInfos == null || partitionInfos.isEmpty()) {
            throw new ResourceNotFoundException("Topic not found: " + topic);
        }

        List<TopicPartition> targets = partitionInfos.stream()
                .map(info -> new TopicPartition(topic, info.partition()))
                .filter(topicPartition -> partition == null || topicPartition.partition() == partition)
                .sorted(Comparator.comparingInt(TopicPartition::partition))
                .toList();

        if (targets.isEmpty()) {
            throw new ResourceNotFoundException("Partition " + partition + " not found in topic " + topic);
        }
        return targets;
    }

    /**
     * Reads up to {@code max} records of one partition between {@code startOffset} and
     * {@code endOffset} (exclusive). Stops early when the time budget is used up.
     */
    private List<InspectedMessage> readPartition(KafkaConsumer<String, String> consumer,
                                                 TopicPartition partition,
                                                 long startOffset,
                                                 long endOffset,
                                                 int max) {
        List<InspectedMessage> collected = new ArrayList<>();
        if (startOffset >= endOffset) {
            return collected; // nothing to read
        }

        consumer.assign(List.of(partition));
        consumer.seek(partition, startOffset);

        long deadline = System.nanoTime()
                + Duration.ofMillis(properties.admin().inspectPollTimeoutMs()).toNanos();

        while (collected.size() < max
                && consumer.position(partition) < endOffset
                && System.nanoTime() < deadline) {
            for (ConsumerRecord<String, String> record : consumer.poll(POLL_TIMEOUT)) {
                // Records written after the end offset was read are not part of this snapshot.
                if (record.offset() >= endOffset || collected.size() >= max) {
                    break;
                }
                collected.add(toMessage(record));
            }
        }
        return collected;
    }

    private InspectedMessage toMessage(ConsumerRecord<String, String> record) {
        Map<String, String> headers = new LinkedHashMap<>();
        for (Header header : record.headers()) {
            String value = header.value() == null ? null : new String(header.value(), StandardCharsets.UTF_8);
            headers.put(header.key(), value);
        }

        String value = record.value();
        if (value != null && value.length() > MAX_VALUE_CHARS) {
            value = value.substring(0, MAX_VALUE_CHARS) + "...[truncated]";
        }

        return new InspectedMessage(record.topic(), record.partition(), record.offset(),
                Instant.ofEpochMilli(record.timestamp()), record.key(), value, headers);
    }

    /**
     * Consumer settings. Deliberately no GROUP_ID: without it the consumer cannot take part in
     * group coordination or commit offsets.
     */
    private Map<String, Object> consumerProperties(int limit) {
        int requestTimeoutMs = (int) properties.admin().requestTimeoutMs();

        Map<String, Object> consumerProperties = new HashMap<>();
        consumerProperties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                kafkaAdmin.getConfigurationProperties().get(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG));
        consumerProperties.put(ConsumerConfig.CLIENT_ID_CONFIG, "diagnostic-inspector-" + UUID.randomUUID());
        consumerProperties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        consumerProperties.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, limit);
        consumerProperties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProperties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProperties.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false);
        consumerProperties.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, requestTimeoutMs);
        consumerProperties.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, Math.min(requestTimeoutMs, 30_000));
        return consumerProperties;
    }
}
