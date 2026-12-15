package com.orderpayment.order.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;

/**
 * Audit trail capturing each Saga transition and compensating action for an order.
 */
@Entity
@Table(name = "saga_step_logs")
public class SagaStepLog {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, length = 64)
    private String orderId;

    @Column(nullable = false, length = 64)
    private String sagaId;

    @Column(nullable = false, length = 64)
    private String step;

    @Column(length = 500)
    private String details;

    @Column(nullable = false, updatable = false)
    private Instant createdAt;

    protected SagaStepLog() {
    }

    public SagaStepLog(String orderId, String sagaId, String step, String details) {
        this.orderId = orderId;
        this.sagaId = sagaId;
        this.step = step;
        this.details = details;
        this.createdAt = Instant.now();
    }

    public Long getId() {
        return id;
    }

    public String getOrderId() {
        return orderId;
    }

    public String getSagaId() {
        return sagaId;
    }

    public String getStep() {
        return step;
    }

    public String getDetails() {
        return details;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }
}
