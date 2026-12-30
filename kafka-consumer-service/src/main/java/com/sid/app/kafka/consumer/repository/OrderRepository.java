package com.sid.app.kafka.consumer.repository;

import com.sid.app.kafka.consumer.entity.OrderEntity;
import java.math.BigDecimal;
import java.util.Optional;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

public interface OrderRepository extends JpaRepository<OrderEntity, Long> {

    Optional<OrderEntity> findByOrderId(String orderId);

    Optional<OrderEntity> findByEventId(String eventId);

    Page<OrderEntity> findByCustomerId(String customerId, Pageable pageable);

    @Query("""
            select count(o) as totalOrders,
                   count(distinct o.customerId) as uniqueCustomers,
                   sum(o.amount) as totalAmount
            from OrderEntity o
            """)
    OrderTotals totals();

    interface OrderTotals {

        long getTotalOrders();

        long getUniqueCustomers();

        /** Null when there are no orders. */
        BigDecimal getTotalAmount();
    }
}
