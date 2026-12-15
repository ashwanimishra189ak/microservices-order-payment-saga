package com.orderpayment.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Command message sent by order-service to payment-service over {@link KafkaTopics#PAYMENT_COMMANDS}.
 */
public record PaymentCommand(
        String eventId,
        CommandType type,
        String orderId,
        String sagaId,
        String customerId,
        BigDecimal amount,
        String reason,
        Instant occurredAt
) {

    public enum CommandType {
        PROCESS,
        REFUND
    }

    public static PaymentCommand process(String orderId, String sagaId, String customerId, BigDecimal amount) {
        return new PaymentCommand(
                UUID.randomUUID().toString(),
                CommandType.PROCESS,
                orderId,
                sagaId,
                customerId,
                amount,
                null,
                Instant.now()
        );
    }

    public static PaymentCommand refund(String orderId, String sagaId, String customerId, BigDecimal amount, String reason) {
        return new PaymentCommand(
                UUID.randomUUID().toString(),
                CommandType.REFUND,
                orderId,
                sagaId,
                customerId,
                amount,
                reason,
                Instant.now()
        );
    }
}
