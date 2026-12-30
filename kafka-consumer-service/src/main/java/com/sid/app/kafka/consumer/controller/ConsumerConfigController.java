package com.sid.app.kafka.consumer.controller;

import com.sid.app.kafka.consumer.config.AppKafkaProperties;
import com.sid.app.kafka.consumer.dto.ConsumerConfigResponse;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Shows the effective configuration of the consumer. Credentials and other secrets are never included. */
@RestController
@RequestMapping("/api/consumer/config")
@Tag(name = "Service configuration", description = "Effective consumer configuration without secrets")
public class ConsumerConfigController {

    private final AppKafkaProperties properties;
    private final String bootstrapServers;
    private final String applicationName;

    public ConsumerConfigController(AppKafkaProperties properties,
                                    @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
                                    @Value("${spring.application.name}") String applicationName) {
        this.properties = properties;
        this.bootstrapServers = bootstrapServers;
        this.applicationName = applicationName;
    }

    @GetMapping
    @Operation(summary = "Consumer mode, concurrency, topics, groups, retry timing and the failure simulation prefixes")
    public ConsumerConfigResponse config() {
        var consumer = properties.consumer();
        var retry = properties.retry();
        var simulation = properties.simulation();
        return new ConsumerConfigResponse(
                applicationName,
                bootstrapServers,
                consumer.mode(),
                consumer.concurrency(),
                new ConsumerConfigResponse.Topics(properties.topics().events(), properties.topics().retry(), properties.topics().dlt()),
                new ConsumerConfigResponse.Groups(consumer.groupId(), consumer.retryGroupId(), consumer.dltGroupId()),
                new ConsumerConfigResponse.Retry(retry.inPlaceMaxRetries(), retry.inPlaceInitialIntervalMs(),
                        retry.inPlaceMultiplier(), retry.inPlaceMaxIntervalMs(), retry.retryTopicDelayMs(),
                        retry.retryTopicMaxRetries(), retry.retryTopicIntervalMs()),
                new ConsumerConfigResponse.Simulation(simulation.failProductPrefix(), simulation.flakyProductPrefix(),
                        simulation.flakyFailures()));
    }
}