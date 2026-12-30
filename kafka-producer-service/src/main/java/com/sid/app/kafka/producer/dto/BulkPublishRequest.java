package com.sid.app.kafka.producer.dto;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Size;
import java.util.List;

/**
 * Request body of the bulk publish endpoint.
 *
 * @param messages between 1 and 500 messages; each one is validated like a single publish request
 */
public record BulkPublishRequest(
        @NotEmpty @Size(max = 500) List<@Valid PublishEventRequest> messages) {
}
