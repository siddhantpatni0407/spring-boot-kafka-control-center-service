package com.sid.app.kafka.consumer.kafka;

import com.sid.app.kafka.consumer.dto.KafkaEventMessage;
import com.sid.app.kafka.consumer.exception.InvalidEventException;
import java.util.List;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.core.log.LogAccessor;
import org.springframework.kafka.support.serializer.SerializationUtils;
import org.springframework.stereotype.Component;

/**
 * Main listener, <b>batch</b> mode ({@code app.kafka.consumer.mode=batch}). One poll() result
 * (up to {@code max.poll.records}) is delivered as a list.
 *
 * <p>Batch mode reduces per-call overhead. The price is coarser failure handling: when record N
 * fails, a {@link BatchListenerFailedException} tells the error handler the index. Records before N
 * are committed, record N is retried or dead-lettered, and the rest of the batch is redelivered.
 */
@Slf4j
@Component
@ConditionalOnProperty(prefix = "app.kafka.consumer", name = "mode", havingValue = "batch")
public class BatchKafkaConsumerService {

    private static final LogAccessor LOGGER = new LogAccessor(BatchKafkaConsumerService.class);

    private final EventRecordHandler handler;

    public BatchKafkaConsumerService(EventRecordHandler handler) {
        this.handler = handler;
    }

    @KafkaListener(
            id = "events-batch-listener",
            topics = "${app.kafka.topics.events}",
            groupId = "${app.kafka.consumer.group-id}",
            containerFactory = "batchKafkaListenerContainerFactory")
    public void onBatch(List<ConsumerRecord<String, KafkaEventMessage>> records) {
        log.info("Received batch of {} records", records.size());
        for (int index = 0; index < records.size(); index++) {
            ConsumerRecord<String, KafkaEventMessage> record = records.get(index);
            try {
                if (record.value() == null) {
                    DeserializationException cause = SerializationUtils.getExceptionFromHeader(record,
                            SerializationUtils.VALUE_DESERIALIZER_EXCEPTION_HEADER, LOGGER);
                    throw cause != null ? cause : new InvalidEventException("Record has no readable value");
                }
                handler.handle(record);
            } catch (RuntimeException e) {
                throw new BatchListenerFailedException("Failed at index " + index, e, index);
            }
        }
    }
}
