package com.orderpayment.payment.service;

import com.orderpayment.events.KafkaTopics;
import com.orderpayment.events.PaymentCommand;
import com.orderpayment.events.PaymentEvent;
import com.orderpayment.payment.domain.CustomerAccount;
import com.orderpayment.payment.domain.Payment;
import com.orderpayment.payment.domain.PaymentStatus;
import com.orderpayment.payment.dto.UpsertAccountRequest;
import com.orderpayment.payment.messaging.KafkaEventPublisher;
import com.orderpayment.payment.repository.CustomerAccountRepository;
import com.orderpayment.payment.repository.PaymentRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;

/**
 * Processes customer payments and Saga refund compensations idempotently.
 */
@Service
public class PaymentProcessingService {

    private final CustomerAccountRepository accountRepository;
    private final PaymentRepository paymentRepository;
    private final IdempotencyService idempotencyService;
    private final KafkaEventPublisher eventPublisher;

    public PaymentProcessingService(
            CustomerAccountRepository accountRepository,
            PaymentRepository paymentRepository,
            IdempotencyService idempotencyService,
            KafkaEventPublisher eventPublisher
    ) {
        this.accountRepository = accountRepository;
        this.paymentRepository = paymentRepository;
        this.idempotencyService = idempotencyService;
        this.eventPublisher = eventPublisher;
    }

    @Transactional
    public CustomerAccount upsertAccount(String customerId, UpsertAccountRequest request) {
        CustomerAccount account = accountRepository.findById(customerId)
                .map(existing -> {
                    existing.setCustomerName(request.customerName());
                    existing.setBalance(request.balance());
                    return existing;
                })
                .orElseGet(() -> new CustomerAccount(customerId, request.customerName(), request.balance()));
        return accountRepository.save(account);
    }

    @Transactional(readOnly = true)
    public CustomerAccount getAccount(String customerId) {
        return accountRepository.findById(customerId)
                .orElseThrow(() -> new PaymentNotFoundException("Customer account not found: " + customerId));
    }

    @Transactional(readOnly = true)
    public List<CustomerAccount> listAccounts() {
        return accountRepository.findAll();
    }

    @Transactional(readOnly = true)
    public Payment getPaymentByOrderId(String orderId) {
        return paymentRepository.findByOrderId(orderId)
                .orElseThrow(() -> new PaymentNotFoundException("Payment not found for order: " + orderId));
    }

    @Transactional
    public void handleCommand(PaymentCommand command) {
        if (!idempotencyService.tryClaim(command.eventId(), command.type().name(), command.orderId())) {
            return;
        }

        switch (command.type()) {
            case PROCESS -> handleProcess(command);
            case REFUND -> handleRefund(command);
        }
    }

    private void handleProcess(PaymentCommand command) {
        Optional<Payment> existingPayment = paymentRepository.findByOrderId(command.orderId());
        if (existingPayment.isPresent()) {
            Payment existing = existingPayment.get();
            if (existing.getStatus() == PaymentStatus.SUCCEEDED) {
                eventPublisher.publish(
                        KafkaTopics.PAYMENT_EVENTS,
                        command.orderId(),
                        PaymentEvent.processed(command.orderId(), command.sagaId(), existing.getCustomerId(), existing.getAmount())
                );
            } else if (existing.getStatus() == PaymentStatus.FAILED) {
                eventPublisher.publish(
                        KafkaTopics.PAYMENT_EVENTS,
                        command.orderId(),
                        PaymentEvent.failed(command.orderId(), command.sagaId(), existing.getCustomerId(), existing.getAmount(), existing.getFailureReason())
                );
            }
            return;
        }

        if (command.amount() == null || command.amount().compareTo(BigDecimal.ZERO) <= 0) {
            String reason = "Payment amount must be positive";
            saveFailedPayment(command, reason);
            eventPublisher.publish(
                    KafkaTopics.PAYMENT_EVENTS,
                    command.orderId(),
                    PaymentEvent.failed(command.orderId(), command.sagaId(), command.customerId(), command.amount(), reason)
            );
            return;
        }

        CustomerAccount account = accountRepository.findByCustomerIdForUpdate(command.customerId()).orElse(null);
        if (account == null) {
            String reason = "Customer account not found: " + command.customerId();
            saveFailedPayment(command, reason);
            eventPublisher.publish(
                    KafkaTopics.PAYMENT_EVENTS,
                    command.orderId(),
                    PaymentEvent.failed(command.orderId(), command.sagaId(), command.customerId(), command.amount(), reason)
            );
            return;
        }

        if (!account.hasSufficientFunds(command.amount())) {
            String reason = "Insufficient funds for customer " + command.customerId()
                    + " (balance=" + account.getBalance() + ", required=" + command.amount() + ")";
            saveFailedPayment(command, reason);
            eventPublisher.publish(
                    KafkaTopics.PAYMENT_EVENTS,
                    command.orderId(),
                    PaymentEvent.failed(command.orderId(), command.sagaId(), command.customerId(), command.amount(), reason)
            );
            return;
        }

        account.debit(command.amount());
        accountRepository.save(account);
        paymentRepository.save(new Payment(
                command.orderId(),
                command.sagaId(),
                command.customerId(),
                command.amount(),
                PaymentStatus.SUCCEEDED,
                null
        ));

        eventPublisher.publish(
                KafkaTopics.PAYMENT_EVENTS,
                command.orderId(),
                PaymentEvent.processed(command.orderId(), command.sagaId(), command.customerId(), command.amount())
        );
    }

    private void handleRefund(PaymentCommand command) {
        Payment payment = paymentRepository.findByOrderId(command.orderId()).orElse(null);
        if (payment == null) {
            eventPublisher.publish(
                    KafkaTopics.PAYMENT_EVENTS,
                    command.orderId(),
                    PaymentEvent.refunded(command.orderId(), command.sagaId(), command.customerId(), BigDecimal.ZERO, command.reason())
            );
            return;
        }

        if (payment.getStatus() == PaymentStatus.SUCCEEDED) {
            accountRepository.findByCustomerIdForUpdate(payment.getCustomerId()).ifPresent(account -> {
                account.credit(payment.getAmount());
                accountRepository.save(account);
            });
            payment.setStatus(PaymentStatus.REFUNDED);
            payment.setFailureReason(command.reason());
            paymentRepository.save(payment);
        }

        eventPublisher.publish(
                KafkaTopics.PAYMENT_EVENTS,
                command.orderId(),
                PaymentEvent.refunded(
                        command.orderId(),
                        command.sagaId(),
                        payment.getCustomerId(),
                        payment.getAmount(),
                        command.reason()
                )
        );
    }

    private void saveFailedPayment(PaymentCommand command, String reason) {
        BigDecimal safeAmount = command.amount() != null ? command.amount() : BigDecimal.ZERO;
        paymentRepository.save(new Payment(
                command.orderId(),
                command.sagaId(),
                command.customerId(),
                safeAmount,
                PaymentStatus.FAILED,
                reason
        ));
    }
}
