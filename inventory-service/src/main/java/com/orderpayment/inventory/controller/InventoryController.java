package com.orderpayment.inventory.controller;

import com.orderpayment.inventory.domain.InventoryItem;
import com.orderpayment.inventory.domain.InventoryReservation;
import com.orderpayment.inventory.dto.UpsertInventoryRequest;
import com.orderpayment.inventory.service.InventoryManagementService;
import jakarta.validation.Valid;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/api/inventory")
public class InventoryController {

    private final InventoryManagementService inventoryService;

    public InventoryController(InventoryManagementService inventoryService) {
        this.inventoryService = inventoryService;
    }

    @GetMapping
    public List<InventoryItem> listInventory() {
        return inventoryService.listItems();
    }

    @GetMapping("/{productId}")
    public InventoryItem getItem(@PathVariable String productId) {
        return inventoryService.getItem(productId);
    }

    @PutMapping("/{productId}")
    public InventoryItem upsertItem(
            @PathVariable String productId,
            @Valid @RequestBody UpsertInventoryRequest request
    ) {
        return inventoryService.upsertItem(productId, request);
    }

    @GetMapping("/reservations/{orderId}")
    public InventoryReservation getReservation(@PathVariable String orderId) {
        return inventoryService.getReservationByOrderId(orderId);
    }
}
