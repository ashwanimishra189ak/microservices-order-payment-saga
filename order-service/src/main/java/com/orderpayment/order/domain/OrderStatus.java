package com.orderpayment.order.domain;

/**
 * Lifecycle states of an order across the distributed Saga.
 */
public enum OrderStatus {
    PENDING,
    INVENTORY_RESERVED,
    COMPLETED,
    COMPENSATING,
    CANCELLED,
    ROLLED_BACK
}
