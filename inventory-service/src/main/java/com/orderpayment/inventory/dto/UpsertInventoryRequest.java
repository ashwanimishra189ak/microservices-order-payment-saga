package com.orderpayment.inventory.dto;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;

public record UpsertInventoryRequest(
        @NotBlank(message = "productName is required")
        String productName,

        @Min(value = 0, message = "availableQuantity must be non-negative")
        int availableQuantity
) {
}
