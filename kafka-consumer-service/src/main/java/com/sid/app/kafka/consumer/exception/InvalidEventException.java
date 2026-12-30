package com.sid.app.kafka.consumer.exception;

/**
 * The event can never be processed (missing fields, bad values). Retrying cannot help, so the
 * error handler sends such records straight to the dead-letter topic.
 */
public class InvalidEventException extends RuntimeException {

    public InvalidEventException(String message) {
        super(message);
    }

    public InvalidEventException(String message, Throwable cause) {
        super(message, cause);
    }
}
