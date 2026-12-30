package com.sid.app.kafka.consumer.service;

import com.sid.app.kafka.consumer.config.AppKafkaProperties;
import com.sid.app.kafka.consumer.dto.OrderPayload;
import com.sid.app.kafka.consumer.exception.RetryableProcessingException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.stereotype.Component;

/**
 * Demo helper that makes retry and dead-letter handling reproducible without breaking anything:
 * <ul>
 *   <li>productId starting with {@code FAIL}: always throws, ends in the dead-letter topic.</li>
 *   <li>productId starting with {@code FLAKY}: fails the first N attempts per event, then succeeds
 *       (recovers through the retry topic).</li>
 * </ul>
 * Prefixes are configurable ({@code app.kafka.simulation.*}); a blank prefix disables the rule.
 */
@Component
public class FailureSimulator {

    private final AppKafkaProperties.Simulation config;
    private final Map<String, AtomicInteger> flakyAttempts = new ConcurrentHashMap<>();

    public FailureSimulator(AppKafkaProperties properties) {
        this.config = properties.simulation();
    }

    public void applyTo(String eventId, OrderPayload order) {
        String productId = order.productId();
        if (matches(productId, config.failProductPrefix())) {
            throw new RetryableProcessingException("Simulated permanent processing failure for product " + productId);
        }
        if (matches(productId, config.flakyProductPrefix())) {
            int attempt = flakyAttempts.computeIfAbsent(eventId, id -> new AtomicInteger()).incrementAndGet();
            if (attempt <= config.flakyFailures()) {
                throw new RetryableProcessingException(
                        "Simulated transient failure, attempt " + attempt + " of " + config.flakyFailures());
            }
            flakyAttempts.remove(eventId);
        }
    }

    private static boolean matches(String productId, String prefix) {
        return prefix != null && !prefix.isBlank() && productId.startsWith(prefix);
    }
}
