package com.sid.app.kafka.consumer.config;

import com.sid.app.kafka.consumer.dto.KafkaEventMessage;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.MicrometerConsumerListener;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;

/**
 * Listener container factories. A factory defines how a {@code @KafkaListener} is run: threads,
 * acknowledgment mode, error handler.
 *
 * <ul>
 *   <li><b>single</b>: record listener, manual acknowledgment ({@code MANUAL_IMMEDIATE}).</li>
 *   <li><b>batch</b>: batch listener, offsets committed after the whole batch ({@code BATCH}).</li>
 *   <li><b>retry</b>: consumes the retry topic with a single thread.</li>
 *   <li><b>dlt</b>: reads the dead-letter topic as plain strings.</li>
 * </ul>
 *
 * <p>Deserialization settings (ErrorHandlingDeserializer, JsonDeserializer, trusted packages,
 * default type) come from {@code spring.kafka.consumer.*} in application.yml.
 */
@Configuration(proxyBeanMethods = false)
public class KafkaConsumerConfig {

    /** Consumer factory for the event topics: JSON values deserialized into KafkaEventMessage. */
    @Bean
    public ConsumerFactory<String, KafkaEventMessage> eventConsumerFactory(KafkaProperties kafkaProperties,
                                                                           MeterRegistry meterRegistry) {
        DefaultKafkaConsumerFactory<String, KafkaEventMessage> factory =
                new DefaultKafkaConsumerFactory<>(kafkaProperties.buildConsumerProperties(null));
        // exposes the Kafka client metrics (kafka_consumer_*) on /actuator/prometheus
        factory.addListener(new MicrometerConsumerListener<>(meterRegistry));
        return factory;
    }

    /** Consumer factory for the dead-letter topic: the value is read as raw text, never parsed. */
    @Bean
    public ConsumerFactory<String, String> deadLetterConsumerFactory(KafkaProperties kafkaProperties) {
        Map<String, Object> consumerProperties = kafkaProperties.buildConsumerProperties(null);
        consumerProperties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        return new DefaultKafkaConsumerFactory<>(consumerProperties);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, KafkaEventMessage> singleKafkaListenerContainerFactory(
            ConsumerFactory<String, KafkaEventMessage> eventConsumerFactory,
            @Qualifier("mainErrorHandler") DefaultErrorHandler errorHandler,
            AppKafkaProperties properties) {
        ConcurrentKafkaListenerContainerFactory<String, KafkaEventMessage> factory =
                baseFactory(eventConsumerFactory, errorHandler);
        factory.setConcurrency(properties.consumer().concurrency());
        // The listener acknowledges after the database commit; the offset is committed immediately.
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        // Adds the kafka_deliveryAttempt header (1, 2, 3, ...) so metrics can tell new messages from retries.
        factory.getContainerProperties().setDeliveryAttemptHeader(true);
        return factory;
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, KafkaEventMessage> batchKafkaListenerContainerFactory(
            ConsumerFactory<String, KafkaEventMessage> eventConsumerFactory,
            @Qualifier("mainErrorHandler") DefaultErrorHandler errorHandler,
            AppKafkaProperties properties) {
        ConcurrentKafkaListenerContainerFactory<String, KafkaEventMessage> factory =
                baseFactory(eventConsumerFactory, errorHandler);
        factory.setConcurrency(properties.consumer().concurrency());
        factory.setBatchListener(true);
        // The container commits after the listener returned for the whole batch.
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.BATCH);
        return factory;
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, KafkaEventMessage> retryKafkaListenerContainerFactory(
            ConsumerFactory<String, KafkaEventMessage> eventConsumerFactory,
            @Qualifier("retryErrorHandler") DefaultErrorHandler errorHandler) {
        ConcurrentKafkaListenerContainerFactory<String, KafkaEventMessage> factory =
                baseFactory(eventConsumerFactory, errorHandler);
        factory.setConcurrency(1);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        // Adds the kafka_deliveryAttempt header (1, 2, 3, ...) so metrics can tell new messages from retries.
        factory.getContainerProperties().setDeliveryAttemptHeader(true);
        return factory;
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> dltKafkaListenerContainerFactory(
            ConsumerFactory<String, String> deadLetterConsumerFactory,
            @Qualifier("deadLetterErrorHandler") DefaultErrorHandler errorHandler) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                baseFactory(deadLetterConsumerFactory, errorHandler);
        factory.setConcurrency(1);
        // Commit after each record; the listener method returns only after the database write.
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
        return factory;
    }

    /** Settings shared by all factories. */
    private <V> ConcurrentKafkaListenerContainerFactory<String, V> baseFactory(
            ConsumerFactory<String, V> consumerFactory,
            DefaultErrorHandler errorHandler) {
        ConcurrentKafkaListenerContainerFactory<String, V> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setCommonErrorHandler(errorHandler);
        // Topics are created through the management API after start up; do not fail while they are missing.
        factory.getContainerProperties().setMissingTopicsFatal(false);
        return factory;
    }
}
