package com.sid.app.kafka.consumer.dto;

import java.util.List;

/**
 * Outcome of replaying several failed events.
 *
 * @param requested number of failed events selected (oldest first)
 * @param replayed  events sent to the main topic again
 * @param failed    events that could not be replayed
 * @param results   one entry per replayed event
 * @param errors    one message per event that could not be replayed
 */
public record BulkReplayResult(int requested, int replayed, int failed, List<ReplayResult> results, List<String> errors) {
}