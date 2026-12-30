package com.sid.app.kafka.consumer.constants;

/**
 * Names shared with the producer service (headers, event types, MDC keys) and the header names
 * written by Spring Kafka's dead-letter publisher.
 */
public final class KafkaConstants {

    /** Kafka header that carries the correlation id of the original HTTP request. */
    public static final String CORRELATION_ID_HEADER = "X-Correlation-Id";

    /** Key used in the logging MDC (referenced by the log pattern in application.yml). */
    public static final String MDC_CORRELATION_ID = "correlationId";

    /** Event type of the order scenario. */
    public static final String ORDER_CREATED = "ORDER_CREATED";

    // --- headers added by DeadLetterPublishingRecoverer -------------------------------------

    public static final String DLT_ORIGINAL_TOPIC = "kafka_dlt-original-topic";
    public static final String DLT_ORIGINAL_PARTITION = "kafka_dlt-original-partition";
    public static final String DLT_ORIGINAL_OFFSET = "kafka_dlt-original-offset";
    public static final String DLT_EXCEPTION_MESSAGE = "kafka_dlt-exception-message";
    public static final String DLT_EXCEPTION_FQCN = "kafka_dlt-exception-fqcn";

    private KafkaConstants() {
        // constants only, no instances
    }
}
