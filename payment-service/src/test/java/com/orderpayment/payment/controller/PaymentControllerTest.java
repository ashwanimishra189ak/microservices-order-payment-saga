package com.orderpayment.payment.controller;

import com.orderpayment.payment.domain.CustomerAccount;
import com.orderpayment.payment.domain.Payment;
import com.orderpayment.payment.domain.PaymentStatus;
import com.orderpayment.payment.service.PaymentNotFoundException;
import com.orderpayment.payment.service.PaymentProcessingService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.math.BigDecimal;
import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@ExtendWith(MockitoExtension.class)
class PaymentControllerTest {

    @Mock
    private PaymentProcessingService paymentService;

    private MockMvc mockMvc;

    @BeforeEach
    void setUp() {
        mockMvc = MockMvcBuilders.standaloneSetup(new PaymentController(paymentService))
                .setControllerAdvice(new GlobalExceptionHandler())
                .build();
    }

    @Test
    void accountsAndPaymentsEndpointsWork() throws Exception {
        CustomerAccount alice = new CustomerAccount("cust-1", "Alice", new BigDecimal("1000.00"));
        when(paymentService.listAccounts()).thenReturn(List.of(alice));
        when(paymentService.upsertAccount(eq("cust-1"), any())).thenReturn(alice);
        when(paymentService.getPaymentByOrderId("ord-1"))
                .thenReturn(new Payment("ord-1", "saga-1", "cust-1", new BigDecimal("250.00"), PaymentStatus.SUCCEEDED, null));

        mockMvc.perform(get("/api/payments/accounts"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].customerId").value("cust-1"));

        mockMvc.perform(put("/api/payments/accounts/cust-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"customerName\":\"Alice\",\"balance\":1000.00}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.balance").value(1000.0));

        mockMvc.perform(get("/api/payments/orders/ord-1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("SUCCEEDED"));
    }

    @Test
    void returns404And400Appropriately() throws Exception {
        when(paymentService.getAccount("missing")).thenThrow(new PaymentNotFoundException("Customer account not found: missing"));

        mockMvc.perform(get("/api/payments/accounts/missing"))
                .andExpect(status().isNotFound());

        mockMvc.perform(put("/api/payments/accounts/cust-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"customerName\":\"\",\"balance\":-5}"))
                .andExpect(status().isBadRequest());
    }
}
