package com.sid.app.kafka.producer.exception;

/** The requested topic, partition or consumer group does not exist. Mapped to HTTP 404. */
public class ResourceNotFoundException extends RuntimeException {

    public ResourceNotFoundException(String message) {
        super(message);
    }
}
