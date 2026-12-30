package com.sid.app.kafka.producer.dto;

/** Response of POST /api/orders. */
public record OrderResponse(String orderId, PublishEventResponse publishResult) {
}
