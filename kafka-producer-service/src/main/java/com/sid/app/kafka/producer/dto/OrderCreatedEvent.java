package com.sid.app.kafka.producer.dto;

import java.math.BigDecimal;

/** Payload of an ORDER_CREATED event. The amount is a {@link BigDecimal}; never use double for money. */
public record OrderCreatedEvent(
        String orderId,
        String customerId,
        String productId,
        int quantity,
        BigDecimal amount) {
}
