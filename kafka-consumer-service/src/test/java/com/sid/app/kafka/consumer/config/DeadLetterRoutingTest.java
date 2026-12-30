package com.sid.app.kafka.consumer.config;

import static org.assertj.core.api.Assertions.assertThat;

import com.sid.app.kafka.consumer.exception.InvalidEventException;
import com.sid.app.kafka.consumer.exception.RetryableProcessingException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.kafka.support.serializer.DeserializationException;

/** Unit test of the routing rule: which topic does a failed record go to next? */
class DeadLetterRoutingTest {

    private static final String EVENTS = "demo_events";
    private static final String RETRY = "demo_events_retry";
    private static final String DLT = "demo_events_dlt";

    private final AppKafkaProperties properties = new AppKafkaProperties(
            new AppKafkaProperties.Topics(EVENTS, RETRY, DLT), null, null, null);

    @Test
    void retryableFailureOnMainTopicGoesToRetryTopic() {
        Exception failure = new ListenerExecutionFailedException("failed", new RetryableProcessingException("db down"));

        assertThat(DeadLetterTopicConfig.destinationFor(recordFrom(EVENTS), failure, properties)).isEqualTo(RETRY);
    }

    @Test
    void failureOnRetryTopicGoesToDeadLetterTopic() {
        Exception failure = new ListenerExecutionFailedException("failed", new RetryableProcessingException("db down"));

        assertThat(DeadLetterTopicConfig.destinationFor(recordFrom(RETRY), failure, properties)).isEqualTo(DLT);
    }

    @Test
    void invalidEventSkipsRetryTopic() {
        Exception failure = new ListenerExecutionFailedException(
                "failed", new InvalidEventException("quantity must be >= 1"));

        assertThat(DeadLetterTopicConfig.destinationFor(recordFrom(EVENTS), failure, properties)).isEqualTo(DLT);
    }

    @Test
    void deserializationFailureSkipsRetryTopic() {
        Exception failure = new DeserializationException("bad json", new byte[]{1}, false, new RuntimeException());

        assertThat(DeadLetterTopicConfig.destinationFor(recordFrom(EVENTS), failure, properties)).isEqualTo(DLT);
    }

    private ConsumerRecord<String, String> recordFrom(String topic) {
        return new ConsumerRecord<>(topic, 0, 0L, "key", "value");
    }
}
