package com.sid.app.kafka.producer.constants;

/**
 * Names shared by the producer and the consumer service. The Kafka headers and the event
 * envelope form the contract between the two microservices.
 */
public final class KafkaConstants {

    /** Name written into every event as {@code sourceService}. */
    public static final String SOURCE_SERVICE = "kafka-producer-service";

    /** HTTP and Kafka header that carries the correlation id. */
    public static final String CORRELATION_ID_HEADER = "X-Correlation-Id";

    /** Kafka header with the unique event id. */
    public static final String EVENT_ID_HEADER = "event-id";

    /** Kafka header with the event type. */
    public static final String EVENT_TYPE_HEADER = "event-type";

    /** Kafka header with the producing service name. */
    public static final String SOURCE_SERVICE_HEADER = "source-service";

    /** Key used in the logging MDC (referenced by the log pattern in application.yml). */
    public static final String MDC_CORRELATION_ID = "correlationId";

    /** Event type of the order scenario. */
    public static final String ORDER_CREATED = "ORDER_CREATED";

    private KafkaConstants() {
        // constants only, no instances
    }
}
