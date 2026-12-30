package com.sid.app.kafka.consumer.dto;

/**
 * A failed event that was sent to the main topic again.
 *
 * @param eventId   id of the replayed event (it keeps its id, so its stored row is updated)
 * @param topic     topic the event was sent to
 * @param partition partition of the new record
 * @param offset    offset of the new record
 * @param key       Kafka message key used for the new record
 */
public record ReplayResult(String eventId, String topic, int partition, long offset, String key) {
}