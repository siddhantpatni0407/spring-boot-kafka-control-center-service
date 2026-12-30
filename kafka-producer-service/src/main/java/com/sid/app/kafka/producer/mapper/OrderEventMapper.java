package com.sid.app.kafka.producer.mapper;

import com.sid.app.kafka.producer.dto.OrderCreatedEvent;
import com.sid.app.kafka.producer.dto.OrderRequest;
import org.springframework.stereotype.Component;

/** Converts the REST request into the event payload published to Kafka. */
@Component
public class OrderEventMapper {

    public OrderCreatedEvent toEvent(String orderId, OrderRequest request) {
        return new OrderCreatedEvent(
                orderId,
                request.customerId(),
                request.productId(),
                request.quantity(),
                request.amount());
    }
}
