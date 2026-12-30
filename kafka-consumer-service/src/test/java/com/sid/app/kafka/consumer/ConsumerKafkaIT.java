package com.sid.app.kafka.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sid.app.kafka.consumer.entity.EventEntity;
import com.sid.app.kafka.consumer.entity.EventProcessingStatus;
import com.sid.app.kafka.consumer.entity.OrderEntity;
import com.sid.app.kafka.consumer.kafka.ConsumerMetrics;
import com.sid.app.kafka.consumer.repository.EventRepository;
import com.sid.app.kafka.consumer.repository.OrderRepository;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

/**
 * End to end test with a real Kafka broker (KRaft) and a real PostgreSQL database.
 *
 * <p>Messages are written in the exact JSON wire format of the producer service, which also acts
 * as a contract test between the two services. Retry delays are shortened through the properties
 * below so the whole retry and dead-letter chain finishes within seconds.
 */
@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "app.kafka.retry.in-place-initial-interval-ms=100",
        "app.kafka.retry.in-place-max-interval-ms=200",
        "app.kafka.retry.retry-topic-delay-ms=300",
        "app.kafka.retry.retry-topic-interval-ms=100",
        "spring.kafka.consumer.properties.metadata.max.age.ms=2000"
})
class ConsumerKafkaIT {

    private static final String EVENTS = "demo_events";
    private static final String RETRY = "demo_events_retry";
    private static final String DLT = "demo_events_dlt";

    private static final Duration TIMEOUT = Duration.ofSeconds(60);

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.9.1")
            .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false");

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16.3-alpine")
            .withDatabaseName("kafka_demo_db");

    /** Plain string producer: writes the JSON exactly as the producer service would. */
    private static KafkaProducer<String, String> producer;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
    }

    @BeforeAll
    static void createTopicsAndProducer() throws Exception {
        // Auto creation is disabled on the broker, so the topics are created up front.
        Map<String, Object> adminConfig = Map.of("bootstrap.servers", KAFKA.getBootstrapServers());
        try (AdminClient admin = AdminClient.create(adminConfig)) {
            admin.createTopics(List.of(
                    new NewTopic(EVENTS, 3, (short) 1),
                    new NewTopic(RETRY, 3, (short) 1),
                    new NewTopic(DLT, 3, (short) 1))).all().get();
        }

        Properties producerConfig = new Properties();
        producerConfig.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        producerConfig.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerConfig.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producer = new KafkaProducer<>(producerConfig);
    }

    @AfterAll
    static void closeProducer() {
        producer.close(Duration.ofSeconds(2));
    }

    @Autowired
    private EventRepository eventRepository;

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private ConsumerMetrics metrics;

    @Autowired
    private TestRestTemplate rest;

    @Autowired
    private ObjectMapper objectMapper;

    // ------------------------------------------------------------------ tests

    @Test
    @DisplayName("consumes an order event, persists event and order, and exposes it through the REST API")
    void consumesAndPersistsOrder() throws Exception {
        String eventId = newId();
        String orderId = "ORD-" + eventId;
        send("CUST-1001", TestData.orderEventJson(eventId, orderId, "PROD-101", 2, "2500.00"));

        EventEntity event = awaitEvent(eventId, EventProcessingStatus.PROCESSED);

        assertThat(event.getEventType()).isEqualTo("ORDER_CREATED");
        assertThat(event.getKafkaTopic()).isEqualTo(EVENTS);
        assertThat(event.getKafkaPartition()).isBetween(0, 2);
        assertThat(event.getKafkaOffset()).isGreaterThanOrEqualTo(0);
        assertThat(event.getCorrelationId()).isEqualTo("corr-" + eventId);
        assertThat(event.getProcessedAt()).isNotNull();
        assertThat(event.getEventPayload()).contains(orderId);

        OrderEntity order = orderRepository.findByOrderId(orderId).orElseThrow();
        assertThat(order.getAmount()).isEqualByComparingTo("2500.00");
        assertThat(order.getQuantity()).isEqualTo(2);

        // the same data through the REST API
        JsonNode body = getJson("/api/events/" + eventId);
        assertThat(body.get("processingStatus").asText()).isEqualTo("PROCESSED");
        assertThat(body.get("kafkaTopic").asText()).isEqualTo(EVENTS);

        JsonNode page = getJson("/api/events?size=5&sort=receivedAt,desc");
        assertThat(page.get("size").asInt()).isEqualTo(5);
        assertThat(page.get("content").size()).isBetween(1, 5);

        assertThat(rest.getForEntity("/api/events/unknown-id", String.class).getStatusCode().value())
                .isEqualTo(404);
        assertThat(rest.getForEntity("/api/events?sort=doesNotExist,asc", String.class).getStatusCode().value())
                .isEqualTo(400);
    }

    @Test
    @DisplayName("a redelivered event id is stored once (idempotent consumer)")
    void duplicateEventIsIgnored() throws Exception {
        String eventId = newId();
        String json = TestData.orderEventJson(eventId, "ORD-" + eventId, "PROD-1", 1, "10.00");
        double duplicatesBefore = duplicateCount();

        // the same message is delivered twice
        send("CUST-1001", json);
        send("CUST-1001", json);

        await().atMost(TIMEOUT).untilAsserted(() ->
                assertThat(duplicateCount()).isGreaterThan(duplicatesBefore));

        long rowsForEvent = eventRepository.findAll().stream()
                .filter(event -> event.getEventId().equals(eventId))
                .count();
        assertThat(rowsForEvent).isEqualTo(1);
        assertThat(orderRepository.findByEventId(eventId)).isPresent();
    }

    @Test
    @DisplayName("an invalid order skips retries and ends in the dead-letter topic as FAILED")
    void invalidEventGoesStraightToDeadLetterTopic() throws Exception {
        String eventId = newId();
        double retryRoutedBefore = metrics.sum("demo.events.retry.routed");

        // quantity 0 violates the validation rules
        send("CUST-1001", TestData.orderEventJson(eventId, "ORD-" + eventId, "PROD-1", 0, "10.00"));

        EventEntity failed = awaitEvent(eventId, EventProcessingStatus.FAILED);

        assertThat(failed.getErrorMessage()).contains("quantity");
        assertThat(failed.getKafkaTopic()).isEqualTo(EVENTS);
        assertThat(orderRepository.findByEventId(eventId)).isEmpty();
        // an invalid event must not use the retry topic
        assertThat(metrics.sum("demo.events.retry.routed")).isEqualTo(retryRoutedBefore);

        assertThat(getJson("/api/events/failed?size=100").get("content").toString()).contains(eventId);
        assertThat(getJson("/api/events/status/FAILED?size=100").get("content").toString()).contains(eventId);
    }

    @Test
    @DisplayName("undeserializable bytes are dead-lettered and stored with a synthetic event id")
    void garbageMessageIsDeadLettered() throws Exception {
        long failedBefore = eventRepository.countByProcessingStatus(EventProcessingStatus.FAILED);

        send("garbage-key", "this is {{ not json");

        await().atMost(TIMEOUT).untilAsserted(() ->
                assertThat(eventRepository.countByProcessingStatus(EventProcessingStatus.FAILED))
                        .isGreaterThan(failedBefore));

        List<EventEntity> invalidEvents = eventRepository.findAll().stream()
                .filter(event -> event.getEventId().startsWith("INVALID-demo_events-"))
                .toList();
        assertThat(invalidEvents).isNotEmpty();
        assertThat(invalidEvents.get(0).getEventPayload()).contains("not json");
        assertThat(invalidEvents.get(0).getEventType()).isEqualTo("UNKNOWN");
    }

    @Test
    @DisplayName("a permanently failing event goes main topic -> retry topic -> dead-letter topic")
    void permanentFailureTravelsThroughRetryTopicToDeadLetterTopic() throws Exception {
        String eventId = newId();
        double retryRoutedBefore = metrics.sum("demo.events.retry.routed");
        double dltRoutedBefore = metrics.sum("demo.events.dlt.routed");

        // product ids starting with FAIL always fail (see FailureSimulator)
        send("CUST-1001", TestData.orderEventJson(eventId, "ORD-" + eventId, "FAIL-77", 1, "10.00"));

        EventEntity failed = awaitEvent(eventId, EventProcessingStatus.FAILED);

        assertThat(failed.getErrorMessage()).contains("Simulated permanent processing failure");
        // the first hop is recorded from the dead-letter headers
        assertThat(failed.getKafkaTopic()).isEqualTo(EVENTS);
        assertThat(metrics.sum("demo.events.retry.routed")).isGreaterThan(retryRoutedBefore);
        assertThat(metrics.sum("demo.events.dlt.routed")).isGreaterThan(dltRoutedBefore);
        assertThat(orderRepository.findByEventId(eventId)).isEmpty();
    }

    @Test
    @DisplayName("a transient failure recovers on the retry topic and is then processed")
    void transientFailureRecoversOnRetryTopic() throws Exception {
        String eventId = newId();

        // product ids starting with FLAKY fail the first attempts and then succeed
        send("CUST-2002", TestData.orderEventJson(eventId, "ORD-" + eventId, "FLAKY-1", 1, "99.90"));

        EventEntity processed = awaitEvent(eventId, EventProcessingStatus.PROCESSED);

        // the event was finally processed from the retry topic
        assertThat(processed.getKafkaTopic()).isEqualTo(RETRY);
        assertThat(orderRepository.findByEventId(eventId)).isPresent();
    }

    @Test
    @DisplayName("a database failure rolls back the whole transaction: no event row, no half written order")
    void databaseFailureRollsBackTransaction() throws Exception {
        String sharedOrderId = "ORD-SHARED-" + newId();
        String firstEventId = newId();
        String secondEventId = newId();

        send("CUST-3003", TestData.orderEventJson(firstEventId, sharedOrderId, "PROD-1", 1, "10.00"));
        awaitEvent(firstEventId, EventProcessingStatus.PROCESSED);

        // Same order id, different event id: the insert into orders violates the unique constraint.
        send("CUST-3003", TestData.orderEventJson(secondEventId, sharedOrderId, "PROD-1", 1, "10.00"));

        EventEntity failed = awaitEvent(secondEventId, EventProcessingStatus.FAILED);
        assertThat(failed.getErrorMessage()).isNotBlank();
        assertThat(orderRepository.findByEventId(secondEventId)).isEmpty();

        long ordersWithSharedId = orderRepository.findAll().stream()
                .filter(order -> order.getOrderId().equals(sharedOrderId))
                .count();
        assertThat(ordersWithSharedId).isEqualTo(1);

        // The only row of the second event is the FAILED one written by the dead-letter consumer;
        // the rolled back transaction left nothing behind.
        long rowsForSecondEvent = eventRepository.findAll().stream()
                .filter(event -> event.getEventId().equals(secondEventId))
                .count();
        assertThat(rowsForSecondEvent).isEqualTo(1);
    }

    @Test
    @DisplayName("consumer statistics combine database counts and runtime counters")
    void statsEndpoint() throws Exception {
        String eventId = newId();
        send("CUST-4004", TestData.orderEventJson(eventId, "ORD-" + eventId, "PROD-9", 3, "30.00"));
        awaitEvent(eventId, EventProcessingStatus.PROCESSED);

        JsonNode stats = getJson("/api/events/consumer-stats");

        long processed = stats.get("storedProcessed").asLong();
        long failed = stats.get("storedFailed").asLong();
        assertThat(processed).isGreaterThanOrEqualTo(1);
        assertThat(stats.get("storedTotal").asLong()).isEqualTo(processed + failed);
        assertThat(stats.get("storedByEventType").has("ORDER_CREATED")).isTrue();
        assertThat(stats.get("runtimeConsumed").asLong()).isGreaterThanOrEqualTo(1);
    }

    // ------------------------------------------------------------------ helpers

    private static String newId() {
        return UUID.randomUUID().toString();
    }

    /** Sends a raw text value to the primary topic. */
    private void send(String key, String json) throws Exception {
        producer.send(new ProducerRecord<>(EVENTS, key, json)).get();
    }

    /** Waits until the event is stored with the expected status and returns it. */
    private EventEntity awaitEvent(String eventId, EventProcessingStatus status) {
        await().atMost(TIMEOUT).pollInterval(Duration.ofMillis(250)).untilAsserted(() ->
                assertThat(eventRepository.findByEventId(eventId))
                        .isPresent()
                        .get()
                        .extracting(EventEntity::getProcessingStatus)
                        .isEqualTo(status));
        return eventRepository.findByEventId(eventId).orElseThrow();
    }

    private double duplicateCount() {
        return metrics.count("demo.events.processed", "result", "duplicate");
    }

    private JsonNode getJson(String url) throws Exception {
        return objectMapper.readTree(rest.getForObject(url, String.class));
    }
}
