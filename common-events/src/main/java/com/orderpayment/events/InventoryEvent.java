package com.orderpayment.events;

import java.time.Instant;
import java.util.UUID;

/**
 * Domain event published by inventory-service to {@link KafkaTopics#INVENTORY_EVENTS}.
 */
public record InventoryEvent(
        String eventId,
        EventType type,
        String orderId,
        String sagaId,
        String productId,
        int quantity,
        String reason,
        Instant occurredAt
) {

    public enum EventType {
        INVENTORY_RESERVED,
        INVENTORY_RESERVATION_FAILED,
        INVENTORY_RELEASED
    }

    public static InventoryEvent reserved(String orderId, String sagaId, String productId, int quantity) {
        return new InventoryEvent(
                UUID.randomUUID().toString(),
                EventType.INVENTORY_RESERVED,
                orderId,
                sagaId,
                productId,
                quantity,
                null,
                Instant.now()
        );
    }

    public static InventoryEvent reservationFailed(String orderId, String sagaId, String productId, int quantity, String reason) {
        return new InventoryEvent(
                UUID.randomUUID().toString(),
                EventType.INVENTORY_RESERVATION_FAILED,
                orderId,
                sagaId,
                productId,
                quantity,
                reason,
                Instant.now()
        );
    }

    public static InventoryEvent released(String orderId, String sagaId, String productId, int quantity, String reason) {
        return new InventoryEvent(
                UUID.randomUUID().toString(),
                EventType.INVENTORY_RELEASED,
                orderId,
                sagaId,
                productId,
                quantity,
                reason,
                Instant.now()
        );
    }
}
