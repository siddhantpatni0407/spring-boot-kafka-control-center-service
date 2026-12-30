package com.sid.app.kafka.consumer.kafka;

import com.sid.app.kafka.consumer.dto.KafkaEventMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Main listener, <b>single record</b> mode ({@code app.kafka.consumer.mode=single}, the default).
 *
 * <p>Acknowledgment is manual: the offset is committed only after the record was processed and
 * stored. If the method throws, nothing is committed and the container's error handler retries,
 * routes to the retry topic or to the dead-letter topic.
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka.consumer", name = "mode", havingValue = "single", matchIfMissing = true)
public class KafkaConsumerService {

    private final EventRecordHandler handler;

    public KafkaConsumerService(EventRecordHandler handler) {
        this.handler = handler;
    }

    @KafkaListener(
            id = "events-single-listener",
            topics = "${app.kafka.topics.events}",
            groupId = "${app.kafka.consumer.group-id}",
            containerFactory = "singleKafkaListenerContainerFactory")
    // Called by Spring Kafka for every record of demo_events. If handle() throws, acknowledge() is
    // never reached, nothing is committed and the container's error handler takes over.
    public void onMessage(ConsumerRecord<String, KafkaEventMessage> record, Acknowledgment acknowledgment) {
        handler.handle(record);
        acknowledgment.acknowledge();
    }
}
