package com.orderpayment.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Domain event published by payment-service to {@link KafkaTopics#PAYMENT_EVENTS}.
 */
public record PaymentEvent(
        String eventId,
        EventType type,
        String orderId,
        String sagaId,
        String customerId,
        BigDecimal amount,
        String reason,
        Instant occurredAt
) {

    public enum EventType {
        PAYMENT_PROCESSED,
        PAYMENT_FAILED,
        PAYMENT_REFUNDED
    }

    public static PaymentEvent processed(String orderId, String sagaId, String customerId, BigDecimal amount) {
        return new PaymentEvent(
                UUID.randomUUID().toString(),
                EventType.PAYMENT_PROCESSED,
                orderId,
                sagaId,
                customerId,
                amount,
                null,
                Instant.now()
        );
    }

    public static PaymentEvent failed(String orderId, String sagaId, String customerId, BigDecimal amount, String reason) {
        return new PaymentEvent(
                UUID.randomUUID().toString(),
                EventType.PAYMENT_FAILED,
                orderId,
                sagaId,
                customerId,
                amount,
                reason,
                Instant.now()
        );
    }

    public static PaymentEvent refunded(String orderId, String sagaId, String customerId, BigDecimal amount, String reason) {
        return new PaymentEvent(
                UUID.randomUUID().toString(),
                EventType.PAYMENT_REFUNDED,
                orderId,
                sagaId,
                customerId,
                amount,
                reason,
                Instant.now()
        );
    }
}
