package com.sid.app.kafka.consumer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

/**
 * Entry point of the Kafka consumer service.
 *
 * <p>The service listens to Kafka topics, stores the events in PostgreSQL and exposes a REST API
 * to read them. {@link ConfigurationPropertiesScan} registers the typed configuration classes.
 */
@SpringBootApplication
@ConfigurationPropertiesScan
public class KafkaConsumerServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(KafkaConsumerServiceApplication.class, args);
    }
}
