package com.orderpayment.events;

/**
 * Canonical Kafka topic names shared across the order, inventory, and payment microservices.
 */
public final class KafkaTopics {

    public static final String INVENTORY_COMMANDS = "inventory-commands";
    public static final String INVENTORY_EVENTS = "inventory-events";
    public static final String PAYMENT_COMMANDS = "payment-commands";
    public static final String PAYMENT_EVENTS = "payment-events";

    private KafkaTopics() {
    }
}
