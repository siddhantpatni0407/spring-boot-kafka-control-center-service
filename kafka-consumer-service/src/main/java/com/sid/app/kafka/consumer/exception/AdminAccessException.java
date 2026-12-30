package com.sid.app.kafka.consumer.exception;

import org.springframework.http.HttpStatus;

/** Missing or wrong admin credentials (401), or admin operations switched off (403). */
public class AdminAccessException extends RuntimeException {

    private final HttpStatus status;

    public AdminAccessException(HttpStatus status, String message) {
        super(message);
        this.status = status;
    }

    public HttpStatus status() {
        return status;
    }
}
