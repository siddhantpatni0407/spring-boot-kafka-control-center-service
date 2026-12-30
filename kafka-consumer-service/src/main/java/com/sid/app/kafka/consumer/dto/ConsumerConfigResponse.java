package com.sid.app.kafka.consumer.dto;

/** Effective, non-secret configuration of the consumer service. */
public record ConsumerConfigResponse(
        String application,
        String bootstrapServers,
        String mode,
        int concurrency,
        Topics topics,
        Groups consumerGroups,
        Retry retry,
        Simulation simulation) {

    public record Topics(String events, String retry, String dlt) {
    }

    public record Groups(String main, String retry, String dlt) {
    }

    public record Retry(
            int inPlaceMaxRetries,
            long inPlaceInitialIntervalMs,
            double inPlaceMultiplier,
            long inPlaceMaxIntervalMs,
            long retryTopicDelayMs,
            long retryTopicMaxRetries,
            long retryTopicIntervalMs) {
    }

    /** Demo helper: product id prefixes that make processing fail on purpose. */
    public record Simulation(String failProductPrefix, String flakyProductPrefix, int flakyFailures) {
    }
}