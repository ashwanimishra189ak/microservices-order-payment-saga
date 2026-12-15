package com.orderpayment.events;

import java.time.Instant;
import java.util.UUID;

/**
 * Command message sent by order-service to inventory-service over {@link KafkaTopics#INVENTORY_COMMANDS}.
 */
public record InventoryCommand(
        String eventId,
        CommandType type,
        String orderId,
        String sagaId,
        String productId,
        int quantity,
        String reason,
        Instant occurredAt
) {

    public enum CommandType {
        RESERVE,
        RELEASE
    }

    public static InventoryCommand reserve(String orderId, String sagaId, String productId, int quantity) {
        return new InventoryCommand(
                UUID.randomUUID().toString(),
                CommandType.RESERVE,
                orderId,
                sagaId,
                productId,
                quantity,
                null,
                Instant.now()
        );
    }

    public static InventoryCommand release(String orderId, String sagaId, String productId, int quantity, String reason) {
        return new InventoryCommand(
                UUID.randomUUID().toString(),
                CommandType.RELEASE,
                orderId,
                sagaId,
                productId,
                quantity,
                reason,
                Instant.now()
        );
    }
}
