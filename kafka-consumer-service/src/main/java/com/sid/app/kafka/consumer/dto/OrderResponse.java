package com.sid.app.kafka.consumer.dto;

import java.math.BigDecimal;
import java.time.Instant;

/** Read model of a stored order. JPA entities are never exposed through the API. */
public record OrderResponse(
        Long id,
        String orderId,
        String eventId,
        String customerId,
        String productId,
        int quantity,
        BigDecimal amount,
        Instant createdAt) {
}
