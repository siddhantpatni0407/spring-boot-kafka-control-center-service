package com.sid.app.kafka.producer.kafka;

import com.sid.app.kafka.producer.constants.KafkaConstants;
import com.sid.app.kafka.producer.dto.KafkaEvent;
import java.time.Clock;
import java.time.Instant;
import java.util.UUID;
import org.slf4j.MDC;
import org.springframework.stereotype.Component;

/**
 * Creates event envelopes and attaches the metadata required by the consumer
 * (event id, type, timestamp, correlation id, source service).
 */
@Component
public class KafkaEventFactory {

    private final Clock clock;

    public KafkaEventFactory(Clock clock) {
        this.clock = clock;
    }

    /**
     * Wraps a payload in a new envelope with a fresh event id and the current time.
     *
     * @param eventType business event type, for example ORDER_CREATED
     * @param payload   business data of the event
     */
    public <T> KafkaEvent<T> create(String eventType, T payload) {
        return new KafkaEvent<>(
                UUID.randomUUID().toString(),
                eventType,
                Instant.now(clock),
                currentCorrelationId(),
                KafkaConstants.SOURCE_SERVICE,
                payload);
    }

    /** Uses the id of the current HTTP request, or generates one when called outside a request. */
    private String currentCorrelationId() {
        String correlationId = MDC.get(KafkaConstants.MDC_CORRELATION_ID);
        return correlationId != null ? correlationId : UUID.randomUUID().toString();
    }
}
