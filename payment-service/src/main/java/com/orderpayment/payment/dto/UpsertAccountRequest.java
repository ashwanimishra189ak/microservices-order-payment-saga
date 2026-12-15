package com.orderpayment.payment.dto;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.math.BigDecimal;

public record UpsertAccountRequest(
        @NotBlank(message = "customerName is required")
        String customerName,

        @NotNull(message = "balance is required")
        @DecimalMin(value = "0.00", message = "balance must be non-negative")
        BigDecimal balance
) {
}
