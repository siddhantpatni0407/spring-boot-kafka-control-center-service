package com.sid.app.kafka.consumer.entity;

/** Outcome stored for each persisted event. */
public enum EventProcessingStatus {
    /** Validated and processed; business data persisted in the same transaction. */
    PROCESSED,
    /** All retries failed (or the message was invalid); the record was routed to the dead-letter topic. */
    FAILED;

    public static EventProcessingStatus fromString(String value) {
        try {
            return valueOf(value.trim().toUpperCase(java.util.Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Unknown status '" + value + "'. Allowed: PROCESSED, FAILED");
        }
    }
}
