package com.sid.app.kafka.producer.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sid.app.kafka.producer.config.AppKafkaProperties;
import com.sid.app.kafka.producer.constants.KafkaConstants;
import com.sid.app.kafka.producer.dto.BulkPublishResponse;
import com.sid.app.kafka.producer.dto.KafkaEvent;
import com.sid.app.kafka.producer.dto.PublishEventRequest;
import com.sid.app.kafka.producer.dto.PublishEventResponse;
import com.sid.app.kafka.producer.dto.PublishMode;
import com.sid.app.kafka.producer.exception.KafkaPublishException;
import com.sid.app.kafka.producer.kafka.KafkaEventFactory;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.slf4j.MDC;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

/**
 * Unit tests of {@link KafkaProducerService} with a mocked {@link KafkaTemplate}.
 * No broker is needed; the broker answers are simulated with completed futures.
 */
@ExtendWith(MockitoExtension.class)
class KafkaProducerServiceTest {

    private static final Instant NOW = Instant.parse("2026-01-01T10:00:00Z");
    private static final String TOPIC = "demo_events";

    @Mock
    private KafkaTemplate<String, Object> kafkaTemplate;

    private final ObjectMapper objectMapper = new ObjectMapper();
    private SimpleMeterRegistry meterRegistry;
    private KafkaProducerService service;

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();

        AppKafkaProperties properties = new AppKafkaProperties(
                new AppKafkaProperties.Topics(TOPIC, "demo_events_retry", "demo_events_dlt", false),
                new AppKafkaProperties.TopicDefaults(3, (short) 1, 1000),
                new AppKafkaProperties.Publish(2000),
                new AppKafkaProperties.Admin(false, 100, 1000, 1000));
        KafkaEventFactory eventFactory = new KafkaEventFactory(Clock.fixed(NOW, ZoneOffset.UTC));

        service = new KafkaProducerService(kafkaTemplate, eventFactory, properties, meterRegistry);
        MDC.put(KafkaConstants.MDC_CORRELATION_ID, "corr-123");
    }

    @AfterEach
    void tearDown() {
        MDC.clear();
    }

    @Test
    @DisplayName("sync publish returns partition/offset and adds event metadata and headers")
    void publishesSynchronouslyWithMetadata() throws Exception {
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenAnswer(invocation -> brokerAck(invocation.getArgument(0), 2, 41L));
        JsonNode payload = objectMapper.readTree("{\"orderId\":\"ORD-1\"}");

        PublishEventResponse response =
                service.publish(new PublishEventRequest(null, "CUST-1", "ORDER_CREATED", payload, null));

        // response contains the broker result
        assertThat(response.status()).isEqualTo("PUBLISHED");
        assertThat(response.topic()).isEqualTo(TOPIC);
        assertThat(response.partition()).isEqualTo(2);
        assertThat(response.offset()).isEqualTo(41L);
        assertThat(response.correlationId()).isEqualTo("corr-123");

        // the record handed to Kafka carries the key, the envelope and the headers
        ProducerRecord<String, Object> sent = captureSentRecord();
        assertThat(sent.key()).isEqualTo("CUST-1");

        @SuppressWarnings("unchecked")
        KafkaEvent<Object> event = (KafkaEvent<Object>) sent.value();
        assertThat(event.eventId()).isNotBlank();
        assertThat(event.eventType()).isEqualTo("ORDER_CREATED");
        assertThat(event.eventTimestamp()).isEqualTo(NOW);
        assertThat(event.correlationId()).isEqualTo("corr-123");
        assertThat(event.sourceService()).isEqualTo("kafka-producer-service");

        assertThat(headerValue(sent, KafkaConstants.CORRELATION_ID_HEADER)).isEqualTo("corr-123");
        assertThat(headerValue(sent, KafkaConstants.EVENT_ID_HEADER)).isEqualTo(event.eventId());
        assertThat(headerValue(sent, KafkaConstants.EVENT_TYPE_HEADER)).isEqualTo("ORDER_CREATED");

        assertThat(publishedCount("success")).isEqualTo(1.0);
    }

    @Test
    @DisplayName("without an explicit key the event id is used as key")
    void usesEventIdAsDefaultKey() throws Exception {
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenAnswer(invocation -> brokerAck(invocation.getArgument(0), 0, 0L));

        service.publish(new PublishEventRequest(null, null, "TEST", objectMapper.readTree("{}"), null));

        ProducerRecord<String, Object> sent = captureSentRecord();
        @SuppressWarnings("unchecked")
        KafkaEvent<Object> event = (KafkaEvent<Object>) sent.value();
        assertThat(sent.key()).isEqualTo(event.eventId());
    }

    @Test
    @DisplayName("broker failure is translated to KafkaPublishException and counted")
    void failsWhenKafkaRejectsRecord() throws Exception {
        CompletableFuture<SendResult<String, Object>> failedSend = new CompletableFuture<>();
        failedSend.completeExceptionally(new TimeoutException("Topic demo_events not present in metadata"));
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(failedSend);

        PublishEventRequest request =
                new PublishEventRequest(null, "k", "TEST", objectMapper.readTree("{}"), null);

        assertThatThrownBy(() -> service.publish(request))
                .isInstanceOf(KafkaPublishException.class)
                .hasMessageContaining("not present in metadata");
        assertThat(publishedCount("failure")).isEqualTo(1.0);
    }

    @Test
    @DisplayName("async publish answers ACCEPTED without partition information")
    void asyncPublishReturnsAccepted() throws Exception {
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenAnswer(invocation -> brokerAck(invocation.getArgument(0), 1, 5L));

        PublishEventResponse response = service.publish(
                new PublishEventRequest(TOPIC, "k", "TEST", objectMapper.readTree("{}"), PublishMode.ASYNC));

        assertThat(response.status()).isEqualTo("ACCEPTED");
        assertThat(response.partition()).isNull();
        assertThat(response.mode()).isEqualTo(PublishMode.ASYNC);
        assertThat(publishedCount("success")).isEqualTo(1.0);
    }

    @Test
    @DisplayName("bulk publish reports partition distribution and partial failures")
    void bulkPublishCountsFailures() throws Exception {
        CompletableFuture<SendResult<String, Object>> failedSend = new CompletableFuture<>();
        failedSend.completeExceptionally(new TimeoutException("boom"));
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenAnswer(invocation -> brokerAck(invocation.getArgument(0), 0, 1L))
                .thenAnswer(invocation -> brokerAck(invocation.getArgument(0), 1, 1L))
                .thenReturn(failedSend);

        JsonNode payload = objectMapper.readTree("{}");
        BulkPublishResponse response = service.publishBulk(List.of(
                new PublishEventRequest(null, "a", "T", payload, null),
                new PublishEventRequest(null, "b", "T", payload, null),
                new PublishEventRequest(null, "c", "T", payload, null)));

        assertThat(response.total()).isEqualTo(3);
        assertThat(response.succeeded()).isEqualTo(2);
        assertThat(response.failed()).isEqualTo(1);
        assertThat(response.partitionDistribution()).containsEntry(0, 1L).containsEntry(1, 1L);
    }

    // ------------------------------------------------------------------ helpers

    /** Simulates the broker acknowledging a record with the given partition and offset. */
    private CompletableFuture<SendResult<String, Object>> brokerAck(ProducerRecord<String, Object> record,
                                                                    int partition,
                                                                    long offset) {
        RecordMetadata metadata = new RecordMetadata(
                new TopicPartition(record.topic(), partition), offset, 0, NOW.toEpochMilli(), 0, 0);
        return CompletableFuture.completedFuture(new SendResult<>(record, metadata));
    }

    private ProducerRecord<String, Object> captureSentRecord() {
        @SuppressWarnings("unchecked")
        ArgumentCaptor<ProducerRecord<String, Object>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafkaTemplate).send(captor.capture());
        return captor.getValue();
    }

    private String headerValue(ProducerRecord<String, Object> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }

    private double publishedCount(String result) {
        return meterRegistry.counter("demo.events.published", "result", result, "topic", TOPIC).count();
    }
}
