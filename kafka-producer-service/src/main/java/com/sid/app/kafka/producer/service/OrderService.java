package com.sid.app.kafka.producer.service;

import com.sid.app.kafka.producer.config.AppKafkaProperties;
import com.sid.app.kafka.producer.constants.KafkaConstants;
import com.sid.app.kafka.producer.dto.KafkaEvent;
import com.sid.app.kafka.producer.dto.OrderCreatedEvent;
import com.sid.app.kafka.producer.dto.OrderRequest;
import com.sid.app.kafka.producer.dto.OrderResponse;
import com.sid.app.kafka.producer.dto.PublishEventResponse;
import com.sid.app.kafka.producer.dto.PublishMode;
import com.sid.app.kafka.producer.kafka.KafkaEventFactory;
import com.sid.app.kafka.producer.mapper.OrderEventMapper;
import java.util.UUID;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

/**
 * Order scenario: turns an order request into an ORDER_CREATED event and publishes it.
 *
 * <p>The customer id is the Kafka message key, so all orders of one customer go to the same
 * partition and are consumed in order.
 */
@Slf4j
@Service
public class OrderService {

    private final KafkaProducerService producerService;
    private final KafkaEventFactory eventFactory;
    private final OrderEventMapper mapper;
    private final AppKafkaProperties properties;

    public OrderService(KafkaProducerService producerService,
                        KafkaEventFactory eventFactory,
                        OrderEventMapper mapper,
                        AppKafkaProperties properties) {
        this.producerService = producerService;
        this.eventFactory = eventFactory;
        this.mapper = mapper;
        this.properties = properties;
    }

    /**
     * Creates the order id and the event, then publishes synchronously so the response contains
     * the partition and offset of the stored record.
     */
    public OrderResponse createOrder(OrderRequest request) {
        String orderId = "ORD-" + UUID.randomUUID();

        OrderCreatedEvent payload = mapper.toEvent(orderId, request);
        KafkaEvent<OrderCreatedEvent> event = eventFactory.create(KafkaConstants.ORDER_CREATED, payload);

        PublishEventResponse result = producerService.publishEvent(
                properties.topics().events(),
                request.customerId(), // message key
                event,
                PublishMode.SYNC);

        log.info("Order accepted : orderId={} customerId={} productId={} quantity={} amount={} eventId={} partition={} offset={}",
                orderId, request.customerId(), request.productId(), request.quantity(), request.amount(),
                result.eventId(), result.partition(), result.offset());
        return new OrderResponse(orderId, result);
    }
}
