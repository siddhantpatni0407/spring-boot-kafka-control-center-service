package com.sid.app.kafka.producer.controller;

import com.sid.app.kafka.producer.config.AppKafkaProperties;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Shows the effective, non-secret configuration of the producer service. Protected with HTTP Basic.
 * Credentials and other secrets are never part of the response.
 */
@RestController
@RequestMapping("/api/kafka/config")
@Tag(name = "Service configuration", description = "Effective producer configuration without secrets (admin protected)")
public class KafkaConfigController {

    private final AppKafkaProperties properties;
    private final String bootstrapServers;
    private final String applicationName;

    public KafkaConfigController(AppKafkaProperties properties,
                                 @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
                                 @Value("${spring.application.name}") String applicationName) {
        this.properties = properties;
        this.bootstrapServers = bootstrapServers;
        this.applicationName = applicationName;
    }

    /** Settings that decide how the service behaves, as they are applied right now. */
    public record ProducerConfig(
            String application,
            String bootstrapServers,
            Topics topics,
            TopicDefaults topicDefaults,
            long publishSyncTimeoutMs,
            Admin admin) {
    }

    public record Topics(String events, String retry, String dlt, boolean bootstrapEnabled) {
    }

    public record TopicDefaults(int partitions, int replicationFactor, long retentionMs) {
    }

    public record Admin(boolean deleteEnabled, int inspectMaxLimit, long inspectPollTimeoutMs, long requestTimeoutMs) {
    }

    @GetMapping
    @Operation(summary = "Effective configuration: topics, topic defaults, timeouts and whether deletion is enabled")
    public ProducerConfig config() {
        AppKafkaProperties.Admin admin = properties.admin();
        return new ProducerConfig(
                applicationName,
                bootstrapServers,
                new Topics(properties.topics().events(), properties.topics().retry(), properties.topics().dlt(),
                        properties.topics().bootstrapEnabled()),
                new TopicDefaults(properties.topicDefaults().partitions(), properties.topicDefaults().replicationFactor(),
                        properties.topicDefaults().retentionMs()),
                properties.publish().syncTimeoutMs(),
                new Admin(admin.deleteEnabled(), admin.inspectMaxLimit(), admin.inspectPollTimeoutMs(), admin.requestTimeoutMs()));
    }
}
