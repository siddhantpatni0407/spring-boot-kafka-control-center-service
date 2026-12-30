package com.sid.app.kafka.producer.controller;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.sid.app.kafka.producer.config.CorrelationIdFilter;
import com.sid.app.kafka.producer.config.SecurityConfig;
import com.sid.app.kafka.producer.dto.OrderResponse;
import com.sid.app.kafka.producer.dto.PublishEventResponse;
import com.sid.app.kafka.producer.dto.PublishMode;
import com.sid.app.kafka.producer.exception.GlobalExceptionHandler;
import com.sid.app.kafka.producer.exception.KafkaPublishException;
import com.sid.app.kafka.producer.service.OrderService;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

/**
 * Web layer test: request validation, status codes and error format of the order endpoint.
 * The service is mocked, so no Kafka is involved.
 */
@WebMvcTest(OrderController.class)
@Import({SecurityConfig.class, GlobalExceptionHandler.class, CorrelationIdFilter.class})
@TestPropertySource(properties = {"app.security.admin.username=test", "app.security.admin.password=test"})
class OrderControllerTest {

    private static final String VALID_ORDER = """
            {"customerId":"CUST-1001","productId":"PROD-101","quantity":2,"amount":2500.00}""";

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private OrderService orderService;

    @Test
    void createsOrder() throws Exception {
        PublishEventResponse published = new PublishEventResponse(
                "evt", "corr", "ORDER_CREATED", "demo_events", "CUST-1001", 1, 10L,
                Instant.parse("2026-01-01T00:00:00Z"), PublishMode.SYNC, "PUBLISHED");
        when(orderService.createOrder(any())).thenReturn(new OrderResponse("ORD-1", published));

        mockMvc.perform(post("/api/orders").contentType(MediaType.APPLICATION_JSON).content(VALID_ORDER))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.orderId").value("ORD-1"))
                .andExpect(jsonPath("$.publishResult.partition").value(1))
                .andExpect(jsonPath("$.publishResult.offset").value(10))
                .andExpect(jsonPath("$.publishResult.status").value("PUBLISHED"));
    }

    @Test
    void rejectsInvalidRequest() throws Exception {
        String invalidOrder = """
                {"customerId":"","productId":"PROD-101","quantity":0,"amount":-5}""";

        mockMvc.perform(post("/api/orders").contentType(MediaType.APPLICATION_JSON).content(invalidOrder))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.title").value("Validation failed"))
                .andExpect(jsonPath("$.errors").isArray());

        // an invalid request must never reach the service (and therefore never Kafka)
        verifyNoInteractions(orderService);
    }

    @Test
    void rejectsMalformedJson() throws Exception {
        mockMvc.perform(post("/api/orders").contentType(MediaType.APPLICATION_JSON).content("{not json"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void returns503WhenKafkaIsUnavailable() throws Exception {
        when(orderService.createOrder(any()))
                .thenThrow(new KafkaPublishException("Could not publish", new RuntimeException()));

        mockMvc.perform(post("/api/orders").contentType(MediaType.APPLICATION_JSON).content(VALID_ORDER))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.title").value("Kafka publish failed"));
    }

    @Test
    void adminApiRequiresAuthentication() throws Exception {
        mockMvc.perform(post("/api/kafka/messages").contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isUnauthorized());
    }
}
