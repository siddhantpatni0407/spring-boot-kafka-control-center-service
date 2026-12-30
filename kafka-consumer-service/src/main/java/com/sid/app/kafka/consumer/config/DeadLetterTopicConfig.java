package com.sid.app.kafka.consumer.config;

import com.sid.app.kafka.consumer.exception.InvalidEventException;
import com.sid.app.kafka.consumer.kafka.ConsumerMetrics;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.LinkedHashMap;
import java.util.Map;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.MicrometerProducerListener;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.messaging.converter.MessageConversionException;
import org.springframework.util.backoff.FixedBackOff;

/**
 * Retry and dead-letter wiring.
 *
 * <pre>
 *  demo_events       --(fails; in-place retries with exponential back off)--> demo_events_retry
 *  demo_events_retry --(fails; fixed back off retries)----------------------> demo_events_dlt
 *  invalid or undeserializable record --------------------------------------> demo_events_dlt (no retry)
 * </pre>
 *
 * <p>A {@link DefaultErrorHandler} decides how often a failed record is retried. When the retries
 * are used up, the {@link DeadLetterPublishingRecoverer} publishes the record to the next topic.
 */
@Slf4j
@Configuration(proxyBeanMethods = false)
public class DeadLetterTopicConfig {

    private static final long DEAD_LETTER_RETRY_INTERVAL_MS = 2000L;

    /** Publishes parsed events (serialized as JSON). */
    @Bean
    public KafkaTemplate<String, Object> jsonDeadLetterTemplate(KafkaProperties kafkaProperties,
                                                                MeterRegistry meterRegistry) {
        DefaultKafkaProducerFactory<String, Object> factory =
                new DefaultKafkaProducerFactory<>(kafkaProperties.buildProducerProperties(null));
        factory.addListener(new MicrometerProducerListener<>(meterRegistry));
        return new KafkaTemplate<>(factory);
    }

    /** Publishes records that could not be deserialized: the original bytes are forwarded unchanged. */
    @Bean
    public KafkaTemplate<String, byte[]> bytesDeadLetterTemplate(KafkaProperties kafkaProperties) {
        Map<String, Object> producerProperties = kafkaProperties.buildProducerProperties(null);
        producerProperties.put("value.serializer", ByteArraySerializer.class);
        return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(producerProperties));
    }

    /**
     * Publishes a failed record to the retry topic or the dead-letter topic.
     *
     * <p>The recoverer needs one template per value type: raw bytes (undeserializable record) and
     * objects (parsed event). The map is ordered, the first template whose type matches is used.
     */
    @Bean
    public DeadLetterPublishingRecoverer deadLetterPublishingRecoverer(
            @Qualifier("jsonDeadLetterTemplate") KafkaTemplate<String, Object> jsonTemplate,
            @Qualifier("bytesDeadLetterTemplate") KafkaTemplate<String, byte[]> bytesTemplate,
            AppKafkaProperties properties,
            ConsumerMetrics metrics) {
        Map<Class<?>, KafkaOperations<?, ?>> templates = new LinkedHashMap<>();
        templates.put(byte[].class, bytesTemplate);
        templates.put(Object.class, jsonTemplate);

        return new DeadLetterPublishingRecoverer(templates, (record, exception) -> {
            String destination = destinationFor(record, exception, properties);

            if (destination.equals(properties.topics().retry())) {
                metrics.routedToRetryTopic();
            } else {
                metrics.routedToDeadLetterTopic();
            }
            log.warn("Routing record topic={} partition={} offset={} to {} because: {}",
                    record.topic(), record.partition(), record.offset(), destination, rootMessage(exception));

            // A negative partition lets the producer choose the partition from the message key.
            return new TopicPartition(destination, -1);
        });
    }

    /**
     * Error handler of the main listener: a few blocking retries with exponential back off, then
     * the record is recovered (published to the retry topic). Invalid records are not retried.
     */
    @Bean
    public DefaultErrorHandler mainErrorHandler(DeadLetterPublishingRecoverer recoverer,
                                                AppKafkaProperties properties) {
        AppKafkaProperties.Retry retry = properties.retry();

        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(retry.inPlaceMaxRetries());
        backOff.setInitialInterval(retry.inPlaceInitialIntervalMs());
        backOff.setMultiplier(retry.inPlaceMultiplier());
        backOff.setMaxInterval(retry.inPlaceMaxIntervalMs());

        return configure(new DefaultErrorHandler(recoverer, backOff));
    }

    /** Error handler of the retry listener: fixed back off, then the dead-letter topic. */
    @Bean
    public DefaultErrorHandler retryErrorHandler(DeadLetterPublishingRecoverer recoverer,
                                                 AppKafkaProperties properties) {
        AppKafkaProperties.Retry retry = properties.retry();
        FixedBackOff backOff = new FixedBackOff(retry.retryTopicIntervalMs(), retry.retryTopicMaxRetries());

        return configure(new DefaultErrorHandler(recoverer, backOff));
    }

    /**
     * Error handler of the dead-letter listener. Only database problems can fail there, so the
     * handler keeps retrying instead of dropping the record.
     */
    @Bean
    public DefaultErrorHandler deadLetterErrorHandler() {
        FixedBackOff endlessBackOff = new FixedBackOff(DEAD_LETTER_RETRY_INTERVAL_MS, FixedBackOff.UNLIMITED_ATTEMPTS);
        return new DefaultErrorHandler(endlessBackOff);
    }

    private DefaultErrorHandler configure(DefaultErrorHandler handler) {
        // Retrying cannot fix an invalid event, so such records go straight to the dead-letter topic.
        handler.addNotRetryableExceptions(InvalidEventException.class);

        // With manual acknowledgment the offset of a recovered record must be committed explicitly,
        // otherwise the record would be delivered again after a restart or rebalance.
        handler.setCommitRecovered(true);
        return handler;
    }

    /**
     * Decides where a failed record goes next.
     * <ul>
     *   <li>failed on the retry topic: dead-letter topic</li>
     *   <li>invalid or undeserializable: dead-letter topic</li>
     *   <li>otherwise: retry topic</li>
     * </ul>
     */
    static String destinationFor(ConsumerRecord<?, ?> record, Exception exception, AppKafkaProperties properties) {
        boolean failedOnRetryTopic = record.topic().equals(properties.topics().retry());
        if (failedOnRetryTopic || isNotRetryable(exception)) {
            return properties.topics().dlt();
        }
        return properties.topics().retry();
    }

    /** Walks the cause chain, because Spring wraps listener errors in ListenerExecutionFailedException. */
    private static boolean isNotRetryable(Throwable throwable) {
        for (Throwable current = throwable; current != null; current = nextCause(current)) {
            if (current instanceof InvalidEventException
                    || current instanceof DeserializationException
                    || current instanceof MessageConversionException) {
                return true;
            }
        }
        return false;
    }

    private static Throwable nextCause(Throwable throwable) {
        return throwable.getCause() == throwable ? null : throwable.getCause();
    }

    private static String rootMessage(Throwable throwable) {
        Throwable root = throwable;
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        return root.getClass().getSimpleName() + ": " + root.getMessage();
    }
}
