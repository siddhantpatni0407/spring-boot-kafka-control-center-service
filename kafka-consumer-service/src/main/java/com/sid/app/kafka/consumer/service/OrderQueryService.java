package com.sid.app.kafka.consumer.service;

import com.sid.app.kafka.consumer.dto.OrderResponse;
import com.sid.app.kafka.consumer.dto.OrderSummaryResponse;
import com.sid.app.kafka.consumer.dto.PagedResponse;
import com.sid.app.kafka.consumer.entity.OrderEntity;
import com.sid.app.kafka.consumer.exception.ResourceNotFoundException;
import com.sid.app.kafka.consumer.repository.OrderRepository;
import com.sid.app.kafka.consumer.repository.OrderRepository.OrderTotals;
import java.math.BigDecimal;
import java.math.RoundingMode;
import org.springframework.data.domain.Sort;
import org.springframework.data.domain.PageRequest;
import java.util.List;
import org.springframework.data.domain.Pageable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Read access to the orders created while processing ORDER_CREATED events. */
@Service
@Transactional(readOnly = true)
public class OrderQueryService {

    private final OrderRepository orderRepository;

    public OrderQueryService(OrderRepository orderRepository) {
        this.orderRepository = orderRepository;
    }

    public PagedResponse<OrderResponse> findAll(String customerId, Pageable pageable) {
        var page = customerId == null || customerId.isBlank()
                ? orderRepository.findAll(pageable)
                : orderRepository.findByCustomerId(customerId.trim(), pageable);
        return PagedResponse.from(page.map(this::toResponse));
    }

    public OrderResponse findByOrderId(String orderId) {
        return orderRepository.findByOrderId(orderId)
                .map(this::toResponse)
                .orElseThrow(() -> new ResourceNotFoundException("Order not found: " + orderId));
    }

    /** Orders for the export, newest first, optionally for one customer. */
    public List<OrderResponse> export(String customerId, int limit) {
        if (limit < 1 || limit > EventQueryService.MAX_EXPORT_ROWS) {
            throw new IllegalArgumentException("limit must be between 1 and " + EventQueryService.MAX_EXPORT_ROWS);
        }
        PageRequest page = PageRequest.of(0, limit, Sort.by(Sort.Direction.DESC, "createdAt"));
        var orders = customerId == null || customerId.isBlank()
                ? orderRepository.findAll(page)
                : orderRepository.findByCustomerId(customerId.trim(), page);
        return orders.map(this::toResponse).getContent();
    }

    public OrderSummaryResponse summary() {        OrderTotals totals = orderRepository.totals();
        BigDecimal total = totals.getTotalAmount() == null ? BigDecimal.ZERO : totals.getTotalAmount();
        BigDecimal average = totals.getTotalOrders() == 0
                ? BigDecimal.ZERO
                : total.divide(BigDecimal.valueOf(totals.getTotalOrders()), 2, RoundingMode.HALF_UP);
        return new OrderSummaryResponse(
                totals.getTotalOrders(), totals.getUniqueCustomers(), total, average);
    }

    private OrderResponse toResponse(OrderEntity order) {
        return new OrderResponse(
                order.getId(),
                order.getOrderId(),
                order.getEventId(),
                order.getCustomerId(),
                order.getProductId(),
                order.getQuantity(),
                order.getAmount(),
                order.getCreatedAt());
    }
}
