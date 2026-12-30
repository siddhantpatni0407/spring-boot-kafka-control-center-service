package com.sid.app.kafka.consumer.kafka;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.util.concurrent.TimeUnit;
import org.springframework.stereotype.Component;

/**
 * Custom business metrics. Prometheus names (Micrometer converts dots and appends _total):
 * <ul>
 *   <li>demo_events_consumed_total{topic}: NEW messages, first delivery only (retries are not included)</li>
 *   <li>demo_events_processed_total{result="processed|duplicate"}</li>
 *   <li>demo_events_processing_failures_total{topic}</li>
 *   <li>demo_events_retry_attempts_total{stage="in_place|retry_topic"}: re-deliveries of a message</li>
 *   <li>demo_events_recovered_total: messages that succeeded after at least one retry</li>
 *   <li>demo_events_retry_routed_total, demo_events_dlt_routed_total</li>
 *   <li>demo_events_dlt_recorded_total</li>
 *   <li>demo_events_processing_duration_seconds_{count,sum,max}</li>
 * </ul>
 */
@Component
public class ConsumerMetrics {

    private final MeterRegistry registry;
    /** Re-delivery on the main topic: the same record is handled again after a failure. */
    public static final String STAGE_IN_PLACE = "in_place";
    /** Delivery from the retry topic, always a second chance for a message that failed on the main topic. */
    public static final String STAGE_RETRY_TOPIC = "retry_topic";

    private final Counter recovered;
    private final Counter retryRouted;
    private final Counter dltRouted;
    private final Counter dltRecorded;

    public ConsumerMetrics(MeterRegistry registry) {
        this.registry = registry;
        // Registered up front so both stages show 0 in Grafana before the first retry happens.
        for (String stage : new String[] {STAGE_IN_PLACE, STAGE_RETRY_TOPIC}) {
            Counter.builder("demo.events.retry.attempts")
                    .description("Re-deliveries of a message after a failed attempt, by retry stage")
                    .tag("stage", stage)
                    .register(registry);
        }
        this.recovered = Counter.builder("demo.events.recovered")
                .description("Messages that were processed successfully after at least one retry")
                .register(registry);
        this.retryRouted = Counter.builder("demo.events.retry.routed")
                .description("Records published to the retry topic after in-place retries were exhausted")
                .register(registry);
        this.dltRouted = Counter.builder("demo.events.dlt.routed")
                .description("Records published to the dead-letter topic")
                .register(registry);
        this.dltRecorded = Counter.builder("demo.events.dlt.recorded")
                .description("Dead-lettered records stored as FAILED events in PostgreSQL")
                .register(registry);
    }

    /** A message handled for the first time. Retries are counted by {@link #retryAttempt(String)}. */
    public void consumed(String topic) {
        registry.counter("demo.events.consumed", "topic", topic).increment();
    }

    /** A message handled again after a failure. */
    public void retryAttempt(String stage) {
        registry.counter("demo.events.retry.attempts", "stage", stage).increment();
    }

    public void recoveredAfterRetry() {
        recovered.increment();
    }

    public void processed(String result) {
        registry.counter("demo.events.processed", "result", result).increment();
    }

    public void processingFailure(String topic) {
        registry.counter("demo.events.processing.failures", "topic", topic).increment();
    }

    public void routedToRetryTopic() {
        retryRouted.increment();
    }

    public void routedToDeadLetterTopic() {
        dltRouted.increment();
    }

    public void deadLetterRecorded() {
        dltRecorded.increment();
    }

    public void recordDuration(String result, long nanos) {
        Timer.builder("demo.events.processing.duration")
                .description("Time spent processing one record, including the database transaction")
                .tag("result", result)
                .register(registry)
                .record(nanos, TimeUnit.NANOSECONDS);
    }

    public double count(String name, String... tags) {
        Counter counter = registry.find(name).tags(tags).counter();
        return counter == null ? 0 : counter.count();
    }

    /** Sums a counter over all tag combinations. */
    public double sum(String name) {
        return registry.find(name).counters().stream().mapToDouble(Counter::count).sum();
    }
}
