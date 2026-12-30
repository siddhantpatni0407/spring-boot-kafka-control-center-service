package com.sid.app.kafka.consumer.exception;

/** Kafka did not accept a record the service tried to send. Mapped to HTTP 503. */
public class KafkaUnavailableException extends RuntimeException {

    public KafkaUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}