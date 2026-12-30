package com.sid.app.kafka.producer.exception;

/** Raised when a record could not be delivered to Kafka. */
public class KafkaPublishException extends RuntimeException {

    public KafkaPublishException(String message, Throwable cause) {
        super(message, cause);
    }
}
