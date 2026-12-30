package com.sid.app.kafka.consumer.exception;

/** The operation is not possible in the current state (for example pausing a stopped listener). HTTP 409. */
public class ConflictException extends RuntimeException {

    public ConflictException(String message) {
        super(message);
    }
}
