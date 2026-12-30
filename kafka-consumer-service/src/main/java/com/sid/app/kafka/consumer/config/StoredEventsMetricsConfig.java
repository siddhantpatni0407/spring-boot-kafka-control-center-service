package com.sid.app.kafka.consumer.config;

import com.sid.app.kafka.consumer.entity.EventProcessingStatus;
import com.sid.app.kafka.consumer.repository.EventRepository;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.binder.MeterBinder;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Exposes the number of stored events per processing status as {@code demo_events_stored{status}}.
 *
 * <p>The value is read from PostgreSQL when Prometheus scrapes, so it also survives restarts of the
 * service (unlike in-memory counters).
 */
@Slf4j
@Configuration(proxyBeanMethods = false)
public class StoredEventsMetricsConfig {

    @Bean
    public MeterBinder storedEventsMetrics(EventRepository repository) {
        return registry -> {
            for (EventProcessingStatus status : EventProcessingStatus.values()) {
                Gauge.builder("demo.events.stored", repository, repo -> count(repo, status))
                        .description("Events stored in PostgreSQL by processing status")
                        .tag("status", status.name())
                        .register(registry);
            }
        };
    }

    /** Counts rows of one status. A database problem must not break the whole metrics endpoint. */
    private double count(EventRepository repository, EventProcessingStatus status) {
        try {
            return repository.countByProcessingStatus(status);
        } catch (RuntimeException e) {
            log.warn("Could not read stored event count for status {}: {}", status, e.getMessage());
            return Double.NaN;
        }
    }
}
