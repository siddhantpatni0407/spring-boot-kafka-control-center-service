package com.sid.app.kafka.producer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

/**
 * Entry point of the Kafka producer service.
 *
 * <p>The service exposes REST endpoints that publish events to Kafka and a management API
 * that uses the Kafka AdminClient. {@link ConfigurationPropertiesScan} registers the typed
 * configuration classes (for example {@code AppKafkaProperties}).
 */
@SpringBootApplication
@ConfigurationPropertiesScan
public class KafkaProducerServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(KafkaProducerServiceApplication.class, args);
    }
}
