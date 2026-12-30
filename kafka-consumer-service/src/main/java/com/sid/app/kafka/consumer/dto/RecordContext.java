package com.sid.app.kafka.consumer.dto;

import java.time.Instant;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/**
 * Where a message came from (topic, partition, offset) and when it was received.
 */
public record RecordContext(String topic, int partition, long offset, Instant receivedAt) {

    public static RecordContext from(ConsumerRecord<?, ?> record) {
        return new RecordContext(record.topic(), record.partition(), record.offset(), Instant.now());
    }
}
