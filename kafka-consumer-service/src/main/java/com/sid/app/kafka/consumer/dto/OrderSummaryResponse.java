package com.sid.app.kafka.consumer.dto;

import java.math.BigDecimal;

/** Totals over all stored orders. */
public record OrderSummaryResponse(
        long totalOrders,
        long uniqueCustomers,
        BigDecimal totalAmount,
        BigDecimal averageAmount) {
}
