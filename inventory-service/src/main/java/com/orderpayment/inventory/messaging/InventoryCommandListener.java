package com.orderpayment.inventory.messaging;

import com.orderpayment.events.EventJsonCodec;
import com.orderpayment.events.InventoryCommand;
import com.orderpayment.events.KafkaTopics;
import com.orderpayment.inventory.service.InventoryManagementService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class InventoryCommandListener {

    private final InventoryManagementService inventoryService;
    private final EventJsonCodec codec;

    public InventoryCommandListener(InventoryManagementService inventoryService, EventJsonCodec codec) {
        this.inventoryService = inventoryService;
        this.codec = codec;
    }

    @KafkaListener(topics = KafkaTopics.INVENTORY_COMMANDS, groupId = "${spring.kafka.consumer.group-id}")
    public void onInventoryCommand(String payload) {
        InventoryCommand command = codec.fromJson(payload, InventoryCommand.class);
        inventoryService.handleCommand(command);
    }
}
