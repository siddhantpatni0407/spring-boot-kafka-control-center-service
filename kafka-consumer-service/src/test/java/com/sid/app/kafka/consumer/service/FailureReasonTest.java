package com.sid.app.kafka.consumer.service;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class FailureReasonTest {

    @Test
    void groupsErrorsThatOnlyDifferInIdsAndNumbers() {
        String first = "duplicate key value violates unique constraint \"ux_orders_order_id\" Detail: Key (order_id)=(ORD-1798571216826) already exists.";
        String second = "duplicate key value violates unique constraint \"ux_orders_order_id\" Detail: Key (order_id)=(ORD-1798574658360-1) already exists.";

        assertThat(EventQueryService.normalizeReason(first)).isEqualTo(EventQueryService.normalizeReason(second));
        assertThat(EventQueryService.normalizeReason(first)).contains("<id>").doesNotContain("1798571216826");
    }

    @Test
    void replacesUuidsAndKeepsDifferentCausesApart() {
        String a = EventQueryService.normalizeReason("Event 6466ec5f-549d-45a2-b87b-6559ba236afc is invalid");
        String b = EventQueryService.normalizeReason("Simulated permanent processing failure for product FAIL-1");

        assertThat(a).isEqualTo("Event <id> is invalid");
        assertThat(b).isNotEqualTo(a);
    }

    @Test
    void handlesMissingMessages() {
        assertThat(EventQueryService.normalizeReason(null)).isEqualTo("(no error message)");
        assertThat(EventQueryService.normalizeReason("  ")).isEqualTo("(no error message)");
    }
}