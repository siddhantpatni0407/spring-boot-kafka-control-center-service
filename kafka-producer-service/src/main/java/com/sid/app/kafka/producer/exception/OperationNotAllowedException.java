package com.sid.app.kafka.producer.exception;

/** Raised when an operation is disabled by configuration (for example topic deletion). */
public class OperationNotAllowedException extends RuntimeException {

    public OperationNotAllowedException(String message) {
        super(message);
    }
}
