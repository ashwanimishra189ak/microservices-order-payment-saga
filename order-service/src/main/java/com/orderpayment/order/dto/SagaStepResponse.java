package com.orderpayment.order.dto;

import com.orderpayment.order.domain.SagaStepLog;

import java.time.Instant;

public record SagaStepResponse(
        String step,
        String details,
        Instant createdAt
) {
    public static SagaStepResponse from(SagaStepLog log) {
        return new SagaStepResponse(log.getStep(), log.getDetails(), log.getCreatedAt());
    }
}
