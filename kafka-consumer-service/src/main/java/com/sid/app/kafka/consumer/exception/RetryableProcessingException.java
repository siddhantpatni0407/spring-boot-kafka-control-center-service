package com.sid.app.kafka.consumer.exception;

/** A failure that may succeed later, for example a downstream system that is temporarily unavailable. */
public class RetryableProcessingException extends RuntimeException {

    public RetryableProcessingException(String message) {
        super(message);
    }
}
