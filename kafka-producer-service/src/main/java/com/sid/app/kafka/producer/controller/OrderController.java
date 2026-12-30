package com.sid.app.kafka.producer.controller;

import com.sid.app.kafka.producer.dto.OrderRequest;
import com.sid.app.kafka.producer.dto.OrderResponse;
import com.sid.app.kafka.producer.service.OrderService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.security.SecurityRequirements;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

/**
 * Public endpoint of the order scenario. Contains no business logic; it delegates to
 * {@link OrderService}.
 */
@RestController
@RequestMapping("/api/orders")
@Tag(name = "Orders", description = "Order event publishing scenario")
public class OrderController {

    private final OrderService orderService;

    public OrderController(OrderService orderService) {
        this.orderService = orderService;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    @SecurityRequirements
    @Operation(summary = "Create an order and publish an ORDER_CREATED event to demo_events")
    public OrderResponse createOrder(@Valid @RequestBody OrderRequest request) {
        return orderService.createOrder(request);
    }
}
