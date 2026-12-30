package com.sid.app.kafka.producer.exception;

/** Raised when a Kafka AdminClient call fails or Kafka is unreachable. */
public class KafkaAdminException extends RuntimeException {

    public KafkaAdminException(String message, Throwable cause) {
        super(message, cause);
    }
}
