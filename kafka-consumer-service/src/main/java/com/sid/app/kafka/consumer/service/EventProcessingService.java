package com.sid.app.kafka.consumer.service;

import com.sid.app.kafka.consumer.constants.KafkaConstants;
import com.sid.app.kafka.consumer.dto.KafkaEventMessage;
import com.sid.app.kafka.consumer.dto.OrderPayload;
import com.sid.app.kafka.consumer.dto.ProcessingResult;
import com.sid.app.kafka.consumer.dto.RecordContext;
import com.sid.app.kafka.consumer.entity.EventEntity;
import com.sid.app.kafka.consumer.entity.EventProcessingStatus;
import com.sid.app.kafka.consumer.mapper.EventMapper;
import com.sid.app.kafka.consumer.repository.EventRepository;
import com.sid.app.kafka.consumer.repository.OrderRepository;
import java.time.Instant;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Business processing of one event inside a single database transaction.
 *
 * <p><b>Delivery guarantees.</b> Kafka delivers at least once: an offset is committed only after
 * this method succeeded, so a crash between the database commit and the offset commit makes Kafka
 * deliver the record again. Kafka and PostgreSQL do <em>not</em> share a transaction. Duplicates are
 * therefore neutralised here: the unique constraint on {@code events.event_id} plus the
 * {@code existsByEventId} check make the processing idempotent ("effectively once").
 *
 * <p>The event row and the order row are written together, so a failure rolls back both.
 */
@Slf4j
@Service
public class EventProcessingService {

    private final EventRepository eventRepository;
    private final OrderRepository orderRepository;
    private final EventValidator validator;
    private final FailureSimulator failureSimulator;
    private final EventMapper mapper;

    public EventProcessingService(EventRepository eventRepository, OrderRepository orderRepository,
                                  EventValidator validator, FailureSimulator failureSimulator, EventMapper mapper) {
        this.eventRepository = eventRepository;
        this.orderRepository = orderRepository;
        this.validator = validator;
        this.failureSimulator = failureSimulator;
        this.mapper = mapper;
    }

    @Transactional
    public ProcessingResult process(KafkaEventMessage message, RecordContext context) {
        validator.validateEnvelope(message);

        // A FAILED event is not a duplicate: it may be replayed, and then it is processed again and updated.
        EventEntity failedBefore = null;
        if (eventRepository.existsByEventId(message.eventId())) {
            failedBefore = eventRepository.findByEventId(message.eventId())
                    .filter(stored -> stored.getProcessingStatus() == EventProcessingStatus.FAILED)
                    .orElse(null);
            if (failedBefore == null) {
                log.info("Skipped duplicate kafka message : eventId={} topic={} partition={} offset={} (already stored)",
                        message.eventId(), context.topic(), context.partition(), context.offset());
                return ProcessingResult.DUPLICATE;
            }
            log.info("Reprocessing previously failed kafka message : eventId={} topic={} partition={} offset={}",
                    message.eventId(), context.topic(), context.partition(), context.offset());
        }

        OrderPayload order = null;
        if (KafkaConstants.ORDER_CREATED.equals(message.eventType())) {
            order = validator.toValidOrder(message);
            failureSimulator.applyTo(message.eventId(), order);
        }

        if (failedBefore != null) {
            eventRepository.save(mapper.applyReprocessed(failedBefore, message, context, Instant.now()));
        } else {
            eventRepository.save(mapper.toProcessedEntity(message, context, Instant.now()));
        }
        if (order != null) {
            orderRepository.save(mapper.toOrderEntity(message.eventId(), order));
        }
        log.info("Processed kafka message : eventId={} type={} topic={} partition={} offset={} orderStored={}",
                message.eventId(), message.eventType(), context.topic(), context.partition(), context.offset(),
                order != null);
        return ProcessingResult.PROCESSED;
    }
}
