package com.sid.app.kafka.consumer.service;

import com.sid.app.kafka.consumer.dto.ListenerInfoResponse;
import com.sid.app.kafka.consumer.exception.ConflictException;
import com.sid.app.kafka.consumer.exception.ResourceNotFoundException;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.stereotype.Service;

/**
 * Inspects and controls the Kafka listener containers of this service.
 *
 * <ul>
 *   <li><b>pause / resume</b>: stop or continue fetching records while the consumer keeps its group
 *       membership and partitions.</li>
 *   <li><b>stop / start</b>: leave or rejoin the consumer group. A stopped listener makes the group
 *       EMPTY, which is required to reset its offsets.</li>
 * </ul>
 */
@Slf4j
@Service
public class ListenerControlService {

    private final KafkaListenerEndpointRegistry registry;

    public ListenerControlService(KafkaListenerEndpointRegistry registry) {
        this.registry = registry;
    }

    public List<ListenerInfoResponse> list() {
        return registry.getListenerContainerIds().stream()
                .sorted()
                .map(this::get)
                .toList();
    }

    public ListenerInfoResponse get(String id) {
        return toInfo(id, container(id));
    }

    public ListenerInfoResponse pause(String id) {
        MessageListenerContainer container = container(id);
        requireRunning(id, container, "paused");
        container.pause();
        log.warn("Listener paused id={}", id);
        return toInfo(id, container);
    }

    public ListenerInfoResponse resume(String id) {
        MessageListenerContainer container = container(id);
        requireRunning(id, container, "resumed");
        container.resume();
        log.info("Listener resumed id={}", id);
        return toInfo(id, container);
    }

    public ListenerInfoResponse stop(String id) {
        MessageListenerContainer container = container(id);
        if (!container.isRunning()) {
            throw new ConflictException("Listener " + id + " is already stopped.");
        }
        container.stop();
        log.warn("Listener stopped id={}", id);
        return toInfo(id, container);
    }

    public ListenerInfoResponse start(String id) {
        MessageListenerContainer container = container(id);
        if (container.isRunning()) {
            throw new ConflictException("Listener " + id + " is already running.");
        }
        // A pause request survives stop(). Clear it, otherwise the restarted listener would not fetch records.
        if (container.isPauseRequested()) {
            container.resume();
        }
        container.start();
        log.info("Listener started id={}", id);
        return toInfo(id, container);
    }

    private MessageListenerContainer container(String id) {
        MessageListenerContainer container = registry.getListenerContainer(id);
        if (container == null) {
            throw new ResourceNotFoundException("Listener not found: " + id);
        }
        return container;
    }

    private void requireRunning(String id, MessageListenerContainer container, String action) {
        if (!container.isRunning()) {
            throw new ConflictException("Listener " + id + " is stopped and cannot be " + action + ". Start it first.");
        }
    }

    private ListenerInfoResponse toInfo(String id, MessageListenerContainer container) {
        String[] topics = container.getContainerProperties().getTopics();
        List<String> assigned = container.getAssignedPartitions() == null
                ? List.of()
                : container.getAssignedPartitions().stream()
                        .filter(Objects::nonNull)
                        .sorted(Comparator.comparing(TopicPartition::topic).thenComparingInt(TopicPartition::partition))
                        .map(tp -> tp.topic() + "-" + tp.partition())
                        .toList();
        return new ListenerInfoResponse(
                id,
                container.getGroupId(),
                topics == null ? List.of() : Arrays.asList(topics),
                container.isRunning(),
                container.isPauseRequested(),
                assigned);
    }
}
