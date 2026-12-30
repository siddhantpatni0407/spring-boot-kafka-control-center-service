package com.sid.app.kafka.producer;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Integration test with a real Kafka broker (KRaft, started by Testcontainers). The running
 * service is called over HTTP exactly like a client would call it.
 *
 * <p>The tests build on each other (topic is created in test 3 and used afterwards), therefore
 * the execution order is fixed.
 */
@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "app.security.admin.username=it-admin",
        "app.security.admin.password=it-secret",
        "app.kafka.admin.delete-enabled=false"
})
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class ProducerKafkaIT {

    private static final String TOPIC = "demo_events";
    private static final String CREATE_TOPIC_BODY =
            "{\"topicName\":\"" + TOPIC + "\",\"partitions\":3,\"replicationFactor\":1}";

    /** Broker with automatic topic creation disabled, like the docker-compose setup. */
    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.9.1")
            .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false");

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    }

    @Autowired
    private TestRestTemplate rest;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    @Order(1)
    void adminApiRejectsAnonymousCalls() {
        ResponseEntity<String> response = rest.getForEntity("/api/kafka/topics", String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
    }

    @Test
    @Order(2)
    void publishingToMissingTopicFailsWithServiceUnavailable() {
        String order = """
                {"customerId":"CUST-1","productId":"PROD-1","quantity":1,"amount":10.00}""";

        ResponseEntity<String> response = rest.exchange(
                "/api/orders", HttpMethod.POST, new HttpEntity<>(order, jsonHeaders()), String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
    }

    @Test
    @Order(3)
    void createsTopicThroughAdminApi() throws Exception {
        ResponseEntity<String> created = rest.exchange(
                "/api/kafka/topics", HttpMethod.POST, adminRequest(CREATE_TOPIC_BODY), String.class);

        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(objectMapper.readTree(created.getBody()).get("partitionCount").asInt()).isEqualTo(3);

        // creating the same topic again is a conflict
        ResponseEntity<String> duplicate = rest.exchange(
                "/api/kafka/topics", HttpMethod.POST, adminRequest(CREATE_TOPIC_BODY), String.class);
        assertThat(duplicate.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);

        ResponseEntity<String> list = rest.exchange(
                "/api/kafka/topics", HttpMethod.GET, adminRequest(null), String.class);
        assertThat(list.getBody()).contains(TOPIC);
    }

    @Test
    @Order(4)
    void publishedOrderLandsInKafkaWithKeyAndHeaders() throws Exception {
        String order = """
                {"customerId":"CUST-1001","productId":"PROD-101","quantity":2,"amount":2500.00}""";
        HttpHeaders headers = jsonHeaders();
        headers.add("X-Correlation-Id", "it-correlation-1");

        ResponseEntity<String> response = rest.exchange(
                "/api/orders", HttpMethod.POST, new HttpEntity<>(order, headers), String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(response.getHeaders().getFirst("X-Correlation-Id")).isEqualTo("it-correlation-1");

        JsonNode body = objectMapper.readTree(response.getBody());
        int partition = body.at("/publishResult/partition").asInt();
        long offset = body.at("/publishResult/offset").asLong();
        assertThat(body.at("/publishResult/key").asText()).isEqualTo("CUST-1001");

        // read the record back from Kafka with an independent consumer
        ConsumerRecord<String, String> record = readRecord(partition, offset);

        assertThat(record.key()).isEqualTo("CUST-1001");
        assertThat(new String(record.headers().lastHeader("event-type").value())).isEqualTo("ORDER_CREATED");

        JsonNode event = objectMapper.readTree(record.value());
        assertThat(event.get("eventType").asText()).isEqualTo("ORDER_CREATED");
        assertThat(event.get("eventId").asText()).isNotBlank();
        assertThat(event.get("correlationId").asText()).isEqualTo("it-correlation-1");
        assertThat(event.get("sourceService").asText()).isEqualTo("kafka-producer-service");
        assertThat(event.at("/payload/customerId").asText()).isEqualTo("CUST-1001");
        assertThat(event.at("/payload/amount").decimalValue()).isEqualByComparingTo("2500.00");
    }

    @Test
    @Order(5)
    void sameKeyAlwaysGoesToSamePartitionAndInspectionApiShowsMessages() throws Exception {
        String bulkBody = """
                {"messages":[
                 {"key":"K1","eventType":"T","payload":{"n":1}},
                 {"key":"K1","eventType":"T","payload":{"n":2}},
                 {"key":"K1","eventType":"T","payload":{"n":3}},
                 {"key":"K2","eventType":"T","payload":{"n":4}}]}""";

        ResponseEntity<String> bulk = rest.exchange(
                "/api/kafka/messages/bulk", HttpMethod.POST, adminRequest(bulkBody), String.class);

        assertThat(bulk.getStatusCode()).isEqualTo(HttpStatus.OK);
        JsonNode bulkJson = objectMapper.readTree(bulk.getBody());
        assertThat(bulkJson.get("succeeded").asInt()).isEqualTo(4);

        // the three messages with key K1 must be in one partition
        JsonNode results = bulkJson.get("results");
        int partitionOfK1 = results.get(0).get("partition").asInt();
        assertThat(results.get(1).get("partition").asInt()).isEqualTo(partitionOfK1);
        assertThat(results.get(2).get("partition").asInt()).isEqualTo(partitionOfK1);

        // the diagnostic reader returns them
        ResponseEntity<String> inspected = rest.exchange(
                "/api/kafka/topics/" + TOPIC + "/messages?partition=" + partitionOfK1 + "&limit=10",
                HttpMethod.GET, adminRequest(null), String.class);
        assertThat(inspected.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(objectMapper.readTree(inspected.getBody()).get("returned").asInt()).isGreaterThanOrEqualTo(3);

        // the diagnostic reader must not create or touch any consumer group
        ResponseEntity<String> groups = rest.exchange(
                "/api/kafka/consumer-groups", HttpMethod.GET, adminRequest(null), String.class);
        assertThat(groups.getBody()).isEqualTo("[]");

        ResponseEntity<String> partitions = rest.exchange(
                "/api/kafka/topics/" + TOPIC + "/partitions", HttpMethod.GET, adminRequest(null), String.class);
        assertThat(objectMapper.readTree(partitions.getBody())).hasSize(3);
    }

    @Test
    @Order(6)
    void deleteIsDisabledByDefaultAndValidationRejectsBadInput() {
        ResponseEntity<String> delete = rest.exchange(
                "/api/kafka/topics/" + TOPIC, HttpMethod.DELETE, adminRequest(null), String.class);
        assertThat(delete.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);

        String invalidTopic = "{\"topicName\":\"bad name!\",\"partitions\":0,\"replicationFactor\":1}";
        ResponseEntity<String> invalid = rest.exchange(
                "/api/kafka/topics", HttpMethod.POST, adminRequest(invalidTopic), String.class);
        assertThat(invalid.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);

        ResponseEntity<String> unknown = rest.exchange(
                "/api/kafka/topics/does.not.exist", HttpMethod.GET, adminRequest(null), String.class);
        assertThat(unknown.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    }

    // ------------------------------------------------------------------ helpers

    private HttpHeaders jsonHeaders() {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        return headers;
    }

    /** Request with the admin credentials configured in the test properties. */
    private HttpEntity<String> adminRequest(String body) {
        HttpHeaders headers = jsonHeaders();
        headers.setBasicAuth("it-admin", "it-secret");
        return new HttpEntity<>(body, headers);
    }

    /** Reads one record from Kafka without a consumer group. */
    private ConsumerRecord<String, String> readRecord(int partition, long offset) {
        Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(properties)) {
            TopicPartition topicPartition = new TopicPartition(TOPIC, partition);
            consumer.assign(List.of(topicPartition));
            consumer.seek(topicPartition, offset);
            return consumer.poll(Duration.ofSeconds(10)).iterator().next();
        }
    }
}
