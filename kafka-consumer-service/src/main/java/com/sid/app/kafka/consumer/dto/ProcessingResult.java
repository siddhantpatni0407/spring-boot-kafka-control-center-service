package com.sid.app.kafka.consumer.dto;

/**
 * Outcome of processing one record successfully. A failure is not a result but an exception, so
 * that the Kafka error handler can retry or dead-letter the record.
 */
public enum ProcessingResult {

    /** Event stored for the first time. */
    PROCESSED,

    /** Event id was already stored (redelivery); nothing was changed. */
    DUPLICATE
}
