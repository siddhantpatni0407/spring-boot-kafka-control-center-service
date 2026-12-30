package com.sid.app.kafka.consumer.dto;

import java.util.List;

/**
 * State of one Kafka listener container.
 *
 * @param id                 listener id, for example events-single-listener
 * @param groupId            consumer group of the listener
 * @param topics             subscribed topics
 * @param running            container is started
 * @param paused             pause was requested (records are not fetched, the group membership stays)
 * @param assignedPartitions partitions currently assigned, for example demo_events-0
 */
public record ListenerInfoResponse(
        String id,
        String groupId,
        List<String> topics,
        boolean running,
        boolean paused,
        List<String> assignedPartitions) {
}
