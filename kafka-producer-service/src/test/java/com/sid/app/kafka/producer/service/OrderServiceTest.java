package com.sid.app.kafka.producer.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.sid.app.kafka.producer.config.AppKafkaProperties;
import com.sid.app.kafka.producer.dto.KafkaEvent;
import com.sid.app.kafka.producer.dto.OrderCreatedEvent;
import com.sid.app.kafka.producer.dto.OrderRequest;
import com.sid.app.kafka.producer.dto.OrderResponse;
import com.sid.app.kafka.producer.dto.PublishEventResponse;
import com.sid.app.kafka.producer.dto.PublishMode;
import com.sid.app.kafka.producer.kafka.KafkaEventFactory;
import com.sid.app.kafka.producer.mapper.OrderEventMapper;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

/** Unit test of the order scenario: which event is built and which key is used. */
@ExtendWith(MockitoExtension.class)
class OrderServiceTest {

    private static final String TOPIC = "demo_events";

    @Mock
    private KafkaProducerService producerService;

    @Test
    void publishesOrderCreatedEventKeyedByCustomerId() {
        AppKafkaProperties properties = new AppKafkaProperties(
                new AppKafkaProperties.Topics(TOPIC, "retry", "dlt", false),
                new AppKafkaProperties.TopicDefaults(3, (short) 1, 1000),
                new AppKafkaProperties.Publish(1000),
                new AppKafkaProperties.Admin(false, 100, 1000, 1000));
        Clock fixedClock = Clock.fixed(Instant.parse("2026-01-01T00:00:00Z"), ZoneOffset.UTC);
        OrderService service = new OrderService(
                producerService, new KafkaEventFactory(fixedClock), new OrderEventMapper(), properties);

        PublishEventResponse published = new PublishEventResponse(
                "e", "c", "ORDER_CREATED", TOPIC, "CUST-1", 1, 7L, Instant.now(), PublishMode.SYNC, "PUBLISHED");
        when(producerService.publishEvent(eq(TOPIC), eq("CUST-1"), any(), eq(PublishMode.SYNC)))
                .thenReturn(published);

        OrderResponse response =
                service.createOrder(new OrderRequest("CUST-1", "PROD-1", 2, new BigDecimal("2500.00")));

        assertThat(response.orderId()).startsWith("ORD-");
        assertThat(response.publishResult()).isSameAs(published);

        // the event that was handed to the producer service
        @SuppressWarnings("unchecked")
        ArgumentCaptor<KafkaEvent<OrderCreatedEvent>> captor = ArgumentCaptor.forClass(KafkaEvent.class);
        verify(producerService).publishEvent(eq(TOPIC), eq("CUST-1"), captor.capture(), eq(PublishMode.SYNC));

        KafkaEvent<OrderCreatedEvent> event = captor.getValue();
        assertThat(event.eventType()).isEqualTo("ORDER_CREATED");
        assertThat(event.payload().orderId()).isEqualTo(response.orderId());
        assertThat(event.payload().amount()).isEqualByComparingTo("2500.00");
        assertThat(event.payload().customerId()).isEqualTo("CUST-1");
    }
}
