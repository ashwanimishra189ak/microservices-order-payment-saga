package com.orderpayment.payment.controller;

import com.orderpayment.payment.domain.CustomerAccount;
import com.orderpayment.payment.domain.Payment;
import com.orderpayment.payment.dto.UpsertAccountRequest;
import com.orderpayment.payment.service.PaymentProcessingService;
import jakarta.validation.Valid;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/api/payments")
public class PaymentController {

    private final PaymentProcessingService paymentService;

    public PaymentController(PaymentProcessingService paymentService) {
        this.paymentService = paymentService;
    }

    @GetMapping("/accounts")
    public List<CustomerAccount> listAccounts() {
        return paymentService.listAccounts();
    }

    @GetMapping("/accounts/{customerId}")
    public CustomerAccount getAccount(@PathVariable String customerId) {
        return paymentService.getAccount(customerId);
    }

    @PutMapping("/accounts/{customerId}")
    public CustomerAccount upsertAccount(
            @PathVariable String customerId,
            @Valid @RequestBody UpsertAccountRequest request
    ) {
        return paymentService.upsertAccount(customerId, request);
    }

    @GetMapping("/orders/{orderId}")
    public Payment getPaymentByOrder(@PathVariable String orderId) {
        return paymentService.getPaymentByOrderId(orderId);
    }
}
