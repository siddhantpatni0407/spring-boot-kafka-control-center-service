package com.sid.app.kafka.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sid.app.kafka.consumer.dto.KafkaEventMessage;
import java.math.BigDecimal;
import java.time.Instant;

/** Builders for test events. */
public final class TestData {

    public static final ObjectMapper MAPPER = new ObjectMapper();

    private TestData() {
        // helper class, no instances
    }

    /** JSON payload of an ORDER_CREATED event. */
    public static ObjectNode orderPayload(String orderId, String productId, int quantity, String amount) {
        ObjectNode node = MAPPER.createObjectNode();
        node.put("orderId", orderId);
        node.put("customerId", "CUST-1001");
        node.put("productId", productId);
        node.put("quantity", quantity);
        node.set("amount", MAPPER.getNodeFactory().numberNode(new BigDecimal(amount)));
        return node;
    }

    /** A complete ORDER_CREATED event as the consumer sees it after deserialization. */
    public static KafkaEventMessage orderEvent(String eventId,
                                               String orderId,
                                               String productId,
                                               int quantity,
                                               String amount) {
        return new KafkaEventMessage(
                eventId,
                "ORDER_CREATED",
                Instant.parse("2026-01-01T10:00:00Z"),
                "corr-1",
                "kafka-producer-service",
                orderPayload(orderId, productId, quantity, amount));
    }

    /** Same wire format the producer service writes to Kafka. */
    public static String orderEventJson(String eventId,
                                        String orderId,
                                        String productId,
                                        int quantity,
                                        String amount) {
        return """
                {"eventId":"%s","eventType":"ORDER_CREATED","eventTimestamp":"2026-01-01T10:00:00Z",
                 "correlationId":"corr-%s","sourceService":"kafka-producer-service",
                 "payload":{"orderId":"%s","customerId":"CUST-1001","productId":"%s",
                            "quantity":%d,"amount":%s}}"""
                .formatted(eventId, eventId, orderId, productId, quantity, amount);
    }
}
