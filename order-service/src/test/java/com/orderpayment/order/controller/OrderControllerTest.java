package com.orderpayment.order.controller;

import com.orderpayment.order.domain.OrderStatus;
import com.orderpayment.order.dto.OrderResponse;
import com.orderpayment.order.dto.SagaStepResponse;
import com.orderpayment.order.service.OrderNotFoundException;
import com.orderpayment.order.service.OrderSagaOrchestrator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@ExtendWith(MockitoExtension.class)
class OrderControllerTest {

    @Mock
    private OrderSagaOrchestrator orchestrator;

    private MockMvc mockMvc;

    @BeforeEach
    void setUp() {
        mockMvc = MockMvcBuilders.standaloneSetup(new OrderController(orchestrator))
                .setControllerAdvice(new GlobalExceptionHandler())
                .build();
    }

    @Test
    void createOrderReturns201WithIdempotencyKey() throws Exception {
        OrderResponse response = sampleResponse("ord-1", OrderStatus.PENDING);
        when(orchestrator.createOrder(any(), eq("key-123"))).thenReturn(response);

        mockMvc.perform(post("/api/orders")
                        .header("Idempotency-Key", "key-123")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "customerId": "cust-1",
                                  "productId": "SKU-LAPTOP",
                                  "quantity": 2,
                                  "unitPrice": 499.99
                                }
                                """))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.id").value("ord-1"))
                .andExpect(jsonPath("$.status").value("PENDING"));
    }

    @Test
    void createOrderRejectsInvalidPayloadWith400() throws Exception {
        mockMvc.perform(post("/api/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "customerId": "",
                                  "productId": "SKU-LAPTOP",
                                  "quantity": 0,
                                  "unitPrice": 10.00
                                }
                                """))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400));
    }

    @Test
    void getOrderReturns404WhenMissing() throws Exception {
        when(orchestrator.getOrder("missing")).thenThrow(new OrderNotFoundException("missing"));

        mockMvc.perform(get("/api/orders/missing"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.message").value("Order not found: missing"));
    }

    @Test
    void listAndCancelOrderEndpointsWork() throws Exception {
        when(orchestrator.getOrdersByCustomer("cust-1"))
                .thenReturn(List.of(sampleResponse("ord-1", OrderStatus.COMPLETED)));
        when(orchestrator.cancelOrder("ord-1", "Duplicate order"))
                .thenReturn(sampleResponse("ord-1", OrderStatus.COMPENSATING));

        mockMvc.perform(get("/api/orders").param("customerId", "cust-1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].id").value("ord-1"));

        mockMvc.perform(post("/api/orders/ord-1/cancel")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"reason\": \"Duplicate order\"}"))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.status").value("COMPENSATING"));
    }

    private static OrderResponse sampleResponse(String id, OrderStatus status) {
        return new OrderResponse(
                id,
                "saga-1",
                "cust-1",
                "SKU-LAPTOP",
                2,
                new BigDecimal("499.99"),
                new BigDecimal("999.98"),
                status,
                null,
                false,
                false,
                Instant.now(),
                Instant.now(),
                List.of(new SagaStepResponse("ORDER_CREATED", "Created", Instant.now()))
        );
    }
}
