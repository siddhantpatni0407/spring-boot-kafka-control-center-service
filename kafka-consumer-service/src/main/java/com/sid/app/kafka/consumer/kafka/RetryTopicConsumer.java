package com.sid.app.kafka.consumer.kafka;

import com.sid.app.kafka.consumer.config.AppKafkaProperties;
import com.sid.app.kafka.consumer.dto.KafkaEventMessage;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Second processing stage.
 *
 * <p>Records land here after the in-place retries of the main listener were exhausted. The
 * listener waits until the record is {@code retry-topic-delay-ms} old, which gives a failing
 * dependency time to recover, then tries again. When this stage fails too, the record is
 * published to the dead-letter topic (see {@code DeadLetterTopicConfig}).
 *
 * <p>The main topic keeps flowing while records wait here, because this topic has its own consumer.
 */
@Slf4j
@Component
public class RetryTopicConsumer {

    /** Upper bound of one wait, so a wrong clock can never block the listener for long. */
    private static final long MAX_WAIT_MS = 30_000;

    private final EventRecordHandler handler;
    private final long delayMs;

    public RetryTopicConsumer(EventRecordHandler handler, AppKafkaProperties properties) {
        this.handler = handler;
        this.delayMs = properties.retry().retryTopicDelayMs();
    }

    @KafkaListener(
            id = "events-retry-listener",
            topics = "${app.kafka.topics.retry}",
            groupId = "${app.kafka.consumer.retry-group-id}",
            containerFactory = "retryKafkaListenerContainerFactory")
    public void onRetry(ConsumerRecord<String, KafkaEventMessage> record,
                        Acknowledgment acknowledgment) throws InterruptedException {
        waitUntilDue(record);

        // The handler logs "Consumed kafka message" with stage=retry_topic, so this line is DEBUG only.
        log.debug("Retry topic record is due : topic={} partition={} offset={}",
                record.topic(), record.partition(), record.offset());
        handler.handle(record);

        // Commit the offset only after the record was processed successfully.
        acknowledgment.acknowledge();
    }

    /** Sleeps until the record is old enough (record timestamp + configured delay). */
    private void waitUntilDue(ConsumerRecord<?, ?> record) throws InterruptedException {
        long dueTime = record.timestamp() + delayMs;
        long waitMs = Math.min(dueTime - System.currentTimeMillis(), MAX_WAIT_MS);
        if (waitMs > 0) {
            Thread.sleep(waitMs);
        }
    }
}
