package com.sid.app.kafka.producer.dto;

import com.fasterxml.jackson.databind.JsonNode;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

/**
 * Generic message published through {@code POST /api/kafka/messages}.
 *
 * @param topic     target topic, defaults to the primary topic
 * @param key       message key; same key means same partition; defaults to the event id
 * @param eventType business event type, for example ORDER_CREATED
 * @param payload   any JSON value
 * @param mode      SYNC (default) or ASYNC
 */
@Schema(description = "Generic message to publish to Kafka")
public record PublishEventRequest(

        @Schema(description = "Target topic. Defaults to demo_events", example = "demo_events")
        @Size(max = 249)
        @Pattern(regexp = "^$|[A-Za-z0-9._\\-]+", message = "invalid topic name")
        String topic,

        @Schema(description = "Message key. Records with the same key always land in the same partition. "
                + "Defaults to the generated event id.", example = "CUST-1001")
        @Size(max = 128)
        String key,

        @Schema(example = "ORDER_CREATED")
        @NotBlank
        @Size(max = 100)
        String eventType,

        @Schema(description = "Any JSON object",
                example = "{\"orderId\":\"ORD-1\",\"customerId\":\"CUST-1001\",\"productId\":\"PROD-101\","
                        + "\"quantity\":2,\"amount\":2500.00}")
        @NotNull
        JsonNode payload,

        @Schema(description = "SYNC (default) waits for the broker ack, ASYNC returns 202 immediately")
        PublishMode mode) {

    /** Returns the requested mode, or SYNC when the client did not send one. */
    public PublishMode effectiveMode() {
        return mode == null ? PublishMode.SYNC : mode;
    }
}
