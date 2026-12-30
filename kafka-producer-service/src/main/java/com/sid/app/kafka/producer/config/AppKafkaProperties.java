package com.sid.app.kafka.producer.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

/**
 * Application specific Kafka settings bound from {@code app.kafka.*} in application.yml.
 * Each nested record is one group of settings; {@link DefaultValue} supplies the fallback when
 * a property is missing.
 *
 * @param topics        names of the demo topics
 * @param topicDefaults defaults for topics created at start up
 * @param publish       publishing behaviour
 * @param admin         behaviour of the Kafka management API
 */
@Validated
@ConfigurationProperties(prefix = "app.kafka")
public record AppKafkaProperties(
        @Valid @DefaultValue Topics topics,
        @Valid @DefaultValue TopicDefaults topicDefaults,
        @Valid @DefaultValue Publish publish,
        @Valid @DefaultValue Admin admin) {

    /**
     * Logical topic names used by the demo.
     *
     * @param events           primary topic written by this service
     * @param retry            second processing stage used by the consumer
     * @param dlt              dead-letter topic
     * @param bootstrapEnabled create the three topics at start up when true
     */
    public record Topics(
            @NotBlank @DefaultValue("demo_events") String events,
            @NotBlank @DefaultValue("demo_events_retry") String retry,
            @NotBlank @DefaultValue("demo_events_dlt") String dlt,
            @DefaultValue("false") boolean bootstrapEnabled) {
    }

    /**
     * Defaults applied to topics that are created without explicit settings.
     *
     * @param partitions        number of partitions of the primary topic
     * @param replicationFactor copies of each partition (1 on a single broker)
     * @param retentionMs       how long Kafka keeps records, in milliseconds (default 7 days)
     */
    public record TopicDefaults(
            @Min(1) @DefaultValue("3") int partitions,
            @Min(1) @DefaultValue("1") short replicationFactor,
            @Min(1) @DefaultValue("604800000") long retentionMs) {
    }

    /**
     * Publishing behaviour.
     *
     * @param syncTimeoutMs how long a SYNC publish waits for the broker acknowledgement
     */
    public record Publish(@Min(100) @DefaultValue("10000") long syncTimeoutMs) {
    }

    /**
     * Management API behaviour.
     *
     * @param deleteEnabled        topic deletion is refused unless this is true
     * @param inspectMaxLimit      maximum number of messages one inspection call may return
     * @param inspectPollTimeoutMs maximum time one inspection call may spend reading
     * @param requestTimeoutMs     timeout of AdminClient calls
     */
    public record Admin(
            @DefaultValue("false") boolean deleteEnabled,
            @Min(1) @DefaultValue("100") int inspectMaxLimit,
            @Min(100) @DefaultValue("3000") long inspectPollTimeoutMs,
            @Min(100) @DefaultValue("10000") long requestTimeoutMs) {
    }
}
