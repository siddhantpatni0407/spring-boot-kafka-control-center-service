package com.sid.app.kafka.producer.dto;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import java.math.BigDecimal;

/**
 * Request body of {@code POST /api/orders}.
 *
 * <p>The amount is a {@link BigDecimal}: money must never be stored in float or double.
 */
@Schema(description = "Request to create an order and publish an ORDER_CREATED event")
public record OrderRequest(

        @Schema(example = "CUST-1001")
        @NotBlank
        @Size(max = 64)
        @Pattern(regexp = ORDER_ID_PATTERN, message = "must contain only letters, digits, '.', '_' or '-'")
        String customerId,

        @Schema(example = "PROD-101")
        @NotBlank
        @Size(max = 64)
        @Pattern(regexp = ORDER_ID_PATTERN, message = "must contain only letters, digits, '.', '_' or '-'")
        String productId,

        @Schema(example = "2")
        @Min(1)
        int quantity,

        @Schema(example = "2500.00")
        @NotNull
        @DecimalMin(value = "0.01")
        @Digits(integer = 15, fraction = 2)
        BigDecimal amount) {

    /** Letters, digits and the characters . _ - only. */
    private static final String ORDER_ID_PATTERN = "[A-Za-z0-9._\\-]+";
}
