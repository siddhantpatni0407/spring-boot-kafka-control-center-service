package com.sid.app.kafka.producer.config;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.MicrometerProducerListener;
import org.springframework.kafka.core.ProducerFactory;

/**
 * Producer wiring.
 *
 * <p>Serializers and reliability settings (acks, idempotence, timeouts) come from
 * {@code spring.kafka.producer.*} in application.yml. This class only adds Micrometer
 * metrics, so the Kafka client metrics are exposed on /actuator/prometheus.
 */
@Configuration(proxyBeanMethods = false)
public class KafkaProducerConfig {

    /**
     * Creates the producer factory from the properties in application.yml and registers a
     * listener that binds every Kafka producer to the Micrometer registry.
     */
    @Bean
    public ProducerFactory<String, Object> producerFactory(KafkaProperties kafkaProperties,
                                                           MeterRegistry meterRegistry) {
        DefaultKafkaProducerFactory<String, Object> factory =
                new DefaultKafkaProducerFactory<>(kafkaProperties.buildProducerProperties(null));
        factory.addListener(new MicrometerProducerListener<>(meterRegistry));
        return factory;
    }

    /**
     * The template used by the services to send records. Observation is enabled so Spring
     * records timing metrics ({@code spring_kafka_template_*}).
     */
    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate(ProducerFactory<String, Object> producerFactory) {
        KafkaTemplate<String, Object> template = new KafkaTemplate<>(producerFactory);
        template.setObservationEnabled(true);
        return template;
    }
}
