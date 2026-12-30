package com.sid.app.kafka.consumer.controller;

import com.sid.app.kafka.consumer.dto.OrderResponse;
import com.sid.app.kafka.consumer.dto.OrderSummaryResponse;
import com.sid.app.kafka.consumer.dto.PagedResponse;
import com.sid.app.kafka.consumer.service.OrderQueryService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.http.ResponseEntity;
import org.springframework.http.MediaType;
import org.springframework.http.HttpHeaders;
import java.util.List;
import java.util.Arrays;
import java.time.format.DateTimeFormatter;
import java.time.ZoneOffset;
import java.time.Instant;
import java.nio.charset.StandardCharsets;
import com.sid.app.kafka.consumer.util.CsvExport;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.core.JsonProcessingException;
import org.springdoc.core.annotations.ParameterObject;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.data.web.PageableDefault;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** Read API for orders stored by the ORDER_CREATED event handler. */
@RestController
@RequestMapping("/api/orders")
@Tag(name = "Orders", description = "Orders created from consumed ORDER_CREATED events")
public class OrderController {

    private final OrderQueryService orderService;
    private final ObjectMapper objectMapper;

    public OrderController(OrderQueryService orderService, ObjectMapper objectMapper) {
        this.orderService = orderService;
        this.objectMapper = objectMapper;
    }

    @GetMapping
    @Operation(summary = "Orders (page, size, sort=field,asc|desc), optionally for one customer")
    public PagedResponse<OrderResponse> list(
            @RequestParam(required = false) String customerId,
            @ParameterObject
            @PageableDefault(size = 20, sort = "createdAt", direction = Sort.Direction.DESC)
            Pageable pageable) {
        return orderService.findAll(customerId, pageable);
    }

    @GetMapping("/summary")
    @Operation(summary = "Order count, unique customers, total and average amount")
    public OrderSummaryResponse summary() {
        return orderService.summary();
    }

    @GetMapping("/export")
    @Operation(summary = "Download orders as CSV or JSON, optionally for one customer. Max 10000 rows.")
    public ResponseEntity<byte[]> export(@RequestParam(defaultValue = "csv") String format,
                                         @RequestParam(required = false) String customerId,
                                         @RequestParam(defaultValue = "1000") int limit) throws JsonProcessingException {
        List<OrderResponse> orders = orderService.export(customerId, limit);
        String stamp = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss").withZone(ZoneOffset.UTC).format(Instant.now());
        if ("json".equalsIgnoreCase(format)) {
            return ResponseEntity.ok().contentType(MediaType.APPLICATION_JSON)
                    .header(HttpHeaders.CONTENT_DISPOSITION, "attachment; filename=\"orders-" + stamp + ".json\"")
                    .body(objectMapper.writerWithDefaultPrettyPrinter().writeValueAsBytes(orders));
        }
        if (!"csv".equalsIgnoreCase(format)) {
            throw new IllegalArgumentException("format must be csv or json");
        }
        StringBuilder csv = new StringBuilder(CsvExport.BOM).append(CsvExport.row(List.of(
                "orderId", "eventId", "customerId", "productId", "quantity", "amount", "createdAt")));
        for (OrderResponse o : orders) {
            csv.append(CsvExport.row(Arrays.asList(
                    o.orderId(), o.eventId(), o.customerId(), o.productId(), o.quantity(), o.amount(), o.createdAt())));
        }
        return ResponseEntity.ok().contentType(new MediaType("text", "csv", StandardCharsets.UTF_8))
                .header(HttpHeaders.CONTENT_DISPOSITION, "attachment; filename=\"orders-" + stamp + ".csv\"")
                .body(csv.toString().getBytes(StandardCharsets.UTF_8));
    }

    @GetMapping("/{orderId}")    @Operation(summary = "Order by order id")
    public OrderResponse byOrderId(@PathVariable String orderId) {
        return orderService.findByOrderId(orderId);
    }
}
