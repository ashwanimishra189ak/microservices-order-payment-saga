package com.orderpayment.order.dto;

import com.orderpayment.order.domain.Order;
import com.orderpayment.order.domain.OrderStatus;
import com.orderpayment.order.domain.SagaStepLog;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

public record OrderResponse(
        String id,
        String sagaId,
        String customerId,
        String productId,
        int quantity,
        BigDecimal unitPrice,
        BigDecimal totalAmount,
        OrderStatus status,
        String failureReason,
        boolean inventoryReserved,
        boolean paymentCaptured,
        Instant createdAt,
        Instant updatedAt,
        List<SagaStepResponse> sagaSteps
) {
    public static OrderResponse from(Order order, List<SagaStepLog> logs) {
        List<SagaStepResponse> stepResponses = logs.stream()
                .map(SagaStepResponse::from)
                .toList();
        return new OrderResponse(
                order.getId(),
                order.getSagaId(),
                order.getCustomerId(),
                order.getProductId(),
                order.getQuantity(),
                order.getUnitPrice(),
                order.getTotalAmount(),
                order.getStatus(),
                order.getFailureReason(),
                order.isInventoryReserved(),
                order.isPaymentCaptured(),
                order.getCreatedAt(),
                order.getUpdatedAt(),
                stepResponses
        );
    }
}
