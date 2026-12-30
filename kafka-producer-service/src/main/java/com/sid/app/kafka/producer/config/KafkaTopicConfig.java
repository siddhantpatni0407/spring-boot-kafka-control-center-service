package com.sid.app.kafka.producer.config;

import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

/**
 * Kafka administration wiring.
 *
 * <p>Broker side auto topic creation is disabled. Topics are normally created through the
 * management REST API. For convenience the three demo topics can also be created at start up
 * when {@code app.kafka.topics.bootstrap-enabled=true}.
 */
@Configuration(proxyBeanMethods = false)
public class KafkaTopicConfig {

    /**
     * Shared AdminClient used by the management APIs. Spring closes it when the context stops.
     * The timeouts keep the REST API responsive when the broker is unreachable.
     */
    @Bean(destroyMethod = "close")
    public AdminClient adminClient(KafkaAdmin kafkaAdmin,
                                   @Value("${app.kafka.admin.request-timeout-ms:10000}") int requestTimeoutMs) {
        Map<String, Object> properties = new HashMap<>(kafkaAdmin.getConfigurationProperties());
        properties.put("request.timeout.ms", requestTimeoutMs);
        properties.put("default.api.timeout.ms", requestTimeoutMs);
        return AdminClient.create(properties);
    }

    /**
     * Declares the demo topics as {@link NewTopic} beans. Spring's {@link KafkaAdmin} creates
     * every NewTopic bean at start up, so this class is only active when explicitly enabled.
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnProperty(prefix = "app.kafka.topics", name = "bootstrap-enabled", havingValue = "true")
    static class DemoTopics {

        private static final int SUPPORT_TOPIC_PARTITIONS = 3;

        @Bean
        NewTopic eventsTopic(AppKafkaProperties properties) {
            return buildTopic(properties.topics().events(), properties.topicDefaults().partitions(), properties);
        }

        @Bean
        NewTopic retryTopic(AppKafkaProperties properties) {
            return buildTopic(properties.topics().retry(), SUPPORT_TOPIC_PARTITIONS, properties);
        }

        @Bean
        NewTopic deadLetterTopic(AppKafkaProperties properties) {
            return buildTopic(properties.topics().dlt(), SUPPORT_TOPIC_PARTITIONS, properties);
        }

        private NewTopic buildTopic(String name, int partitions, AppKafkaProperties properties) {
            return TopicBuilder.name(name)
                    .partitions(partitions)
                    .replicas(properties.topicDefaults().replicationFactor())
                    .config(TopicConfig.RETENTION_MS_CONFIG,
                            String.valueOf(properties.topicDefaults().retentionMs()))
                    .build();
        }
    }
}
