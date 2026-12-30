package com.sid.app.kafka.producer.exception;

/** The resource already exists, for example creating a topic twice. Mapped to HTTP 409. */
public class ResourceConflictException extends RuntimeException {

    public ResourceConflictException(String message) {
        super(message);
    }
}
