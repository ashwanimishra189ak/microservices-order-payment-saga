package com.orderpayment.inventory.controller;

import com.orderpayment.inventory.domain.InventoryItem;
import com.orderpayment.inventory.domain.InventoryReservation;
import com.orderpayment.inventory.domain.ReservationStatus;
import com.orderpayment.inventory.service.InventoryManagementService;
import com.orderpayment.inventory.service.InventoryNotFoundException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@ExtendWith(MockitoExtension.class)
class InventoryControllerTest {

    @Mock
    private InventoryManagementService inventoryService;

    private MockMvc mockMvc;

    @BeforeEach
    void setUp() {
        mockMvc = MockMvcBuilders.standaloneSetup(new InventoryController(inventoryService))
                .setControllerAdvice(new GlobalExceptionHandler())
                .build();
    }

    @Test
    void listUpsertAndLookupEndpointsWork() throws Exception {
        InventoryItem laptop = new InventoryItem("SKU-LAPTOP", "Developer Laptop", 25);
        when(inventoryService.listItems()).thenReturn(List.of(laptop));
        when(inventoryService.upsertItem(eq("SKU-LAPTOP"), any())).thenReturn(laptop);
        when(inventoryService.getReservationByOrderId("ord-1"))
                .thenReturn(new InventoryReservation("ord-1", "saga-1", "SKU-LAPTOP", 2, ReservationStatus.RESERVED, null));

        mockMvc.perform(get("/api/inventory"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].productId").value("SKU-LAPTOP"));

        mockMvc.perform(put("/api/inventory/SKU-LAPTOP")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"productName\":\"Developer Laptop\",\"availableQuantity\":25}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.availableQuantity").value(25));

        mockMvc.perform(get("/api/inventory/reservations/ord-1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("RESERVED"));
    }

    @Test
    void returns404And400Appropriately() throws Exception {
        when(inventoryService.getItem("MISSING")).thenThrow(new InventoryNotFoundException("Product not found: MISSING"));

        mockMvc.perform(get("/api/inventory/MISSING"))
                .andExpect(status().isNotFound());

        mockMvc.perform(put("/api/inventory/SKU-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"productName\":\"\",\"availableQuantity\":-1}"))
                .andExpect(status().isBadRequest());
    }
}
