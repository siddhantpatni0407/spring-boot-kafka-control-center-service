package com.sid.app.kafka.consumer.dto;

import java.time.Instant;

/**
 * Number of events received in one hour.
 *
 * @param start     start of the hour (UTC)
 * @param processed events stored with status PROCESSED
 * @param failed    events stored with status FAILED
 */
public record TimelineBucket(Instant start, long processed, long failed) {
}
