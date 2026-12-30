package com.sid.app.kafka.consumer.exception;

/** A requested resource (listener, order, ...) does not exist. Mapped to HTTP 404. */
public class ResourceNotFoundException extends RuntimeException {

    public ResourceNotFoundException(String message) {
        super(message);
    }
}
