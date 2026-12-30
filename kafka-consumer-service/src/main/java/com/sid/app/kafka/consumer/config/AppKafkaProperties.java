package com.sid.app.kafka.consumer.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

/**
 * Application specific Kafka settings bound from {@code app.kafka.*} in application.yml.
 *
 * @param topics     names of the three topics
 * @param consumer   consumer group ids, consumption mode and thread count
 * @param retry      retry behaviour of the two processing stages
 * @param simulation demo triggers that make processing fail on purpose
 */
@Validated
@ConfigurationProperties(prefix = "app.kafka")
public record AppKafkaProperties(
        @Valid @DefaultValue Topics topics,
        @Valid @DefaultValue Consumer consumer,
        @Valid @DefaultValue Retry retry,
        @Valid @DefaultValue Simulation simulation) {

    /**
     * Topic names.
     *
     * @param events primary topic that is consumed
     * @param retry  second processing stage
     * @param dlt    dead-letter topic
     */
    public record Topics(
            @NotBlank @DefaultValue("demo_events") String events,
            @NotBlank @DefaultValue("demo_events_retry") String retry,
            @NotBlank @DefaultValue("demo_events_dlt") String dlt) {
    }

    /**
     * Consumer settings.
     *
     * @param groupId      consumer group of the main listener
     * @param retryGroupId consumer group of the retry listener
     * @param dltGroupId   consumer group of the dead-letter listener
     * @param mode         single: one record per listener call. batch: a list of records per call
     * @param concurrency  number of listener threads for the main topic (at most the partition count)
     */
    public record Consumer(
            @NotBlank @DefaultValue("demo-events-consumer-group") String groupId,
            @NotBlank @DefaultValue("demo-events-retry-group") String retryGroupId,
            @NotBlank @DefaultValue("demo-events-dlt-group") String dltGroupId,
            @DefaultValue("single") String mode,
            @Min(1) @DefaultValue("3") int concurrency) {
    }

    /**
     * Two stage retry. Stage 1 retries in place on the main listener (blocking, short back off).
     * When that is exhausted the record is published to the retry topic. The retry listener waits
     * {@code retryTopicDelayMs}, retries again and finally the record goes to the dead-letter topic.
     *
     * @param inPlaceMaxRetries         extra attempts on the main listener
     * @param inPlaceInitialIntervalMs  wait before the first retry
     * @param inPlaceMultiplier         factor applied to the wait after each retry
     * @param inPlaceMaxIntervalMs      upper bound of the wait
     * @param retryTopicDelayMs         minimum age of a record before the retry listener processes it
     * @param retryTopicMaxRetries      extra attempts on the retry listener
     * @param retryTopicIntervalMs      wait between attempts on the retry listener
     */
    public record Retry(
            @Min(0) @DefaultValue("2") int inPlaceMaxRetries,
            @Min(1) @DefaultValue("500") long inPlaceInitialIntervalMs,
            @DefaultValue("2.0") double inPlaceMultiplier,
            @Min(1) @DefaultValue("5000") long inPlaceMaxIntervalMs,
            @Min(0) @DefaultValue("5000") long retryTopicDelayMs,
            @Min(0) @DefaultValue("2") long retryTopicMaxRetries,
            @Min(1) @DefaultValue("1000") long retryTopicIntervalMs) {
    }

    /**
     * Failure simulation so retry and dead-letter handling can be demonstrated on demand.
     *
     * @param failProductPrefix  product ids with this prefix always fail
     * @param flakyProductPrefix product ids with this prefix fail the first attempts, then succeed
     * @param flakyFailures      number of failing attempts for flaky products
     */
    public record Simulation(
            @DefaultValue("FAIL") String failProductPrefix,
            @DefaultValue("FLAKY") String flakyProductPrefix,
            @Min(0) @DefaultValue("3") int flakyFailures) {
    }
}
