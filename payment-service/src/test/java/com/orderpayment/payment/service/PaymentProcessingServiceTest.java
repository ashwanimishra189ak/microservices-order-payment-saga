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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class PaymentProcessingServiceTest {

    @Mock
    private CustomerAccountRepository accountRepository;
    @Mock
    private PaymentRepository paymentRepository;
    @Mock
    private IdempotencyService idempotencyService;
    @Mock
    private KafkaEventPublisher eventPublisher;

    private PaymentProcessingService service;

    @BeforeEach
    void setUp() {
        service = new PaymentProcessingService(accountRepository, paymentRepository, idempotencyService, eventPublisher);
    }

    @Test
    void processCommandDebitsAccountAndPublishesProcessedEvent() {
        CustomerAccount account = new CustomerAccount("cust-1", "Alice", new BigDecimal("1000.00"));
        PaymentCommand command = PaymentCommand.process("ord-1", "saga-1", "cust-1", new BigDecimal("250.00"));

        when(idempotencyService.tryClaim(command.eventId(), "PROCESS", "ord-1")).thenReturn(true);
        when(paymentRepository.findByOrderId("ord-1")).thenReturn(Optional.empty());
        when(accountRepository.findByCustomerIdForUpdate("cust-1")).thenReturn(Optional.of(account));

        service.handleCommand(command);

        assertThat(account.getBalance()).isEqualByComparingTo("750.00");
        verify(paymentRepository).save(any(Payment.class));

        ArgumentCaptor<PaymentEvent> captor = ArgumentCaptor.forClass(PaymentEvent.class);
        verify(eventPublisher).publish(eq(KafkaTopics.PAYMENT_EVENTS), eq("ord-1"), captor.capture());
        assertThat(captor.getValue().type()).isEqualTo(PaymentEvent.EventType.PAYMENT_PROCESSED);
    }

    @Test
    void processCommandFailsWhenInsufficientBalance() {
        CustomerAccount account = new CustomerAccount("cust-low", "Bob", new BigDecimal("20.00"));
        PaymentCommand command = PaymentCommand.process("ord-2", "saga-2", "cust-low", new BigDecimal("250.00"));

        when(idempotencyService.tryClaim(command.eventId(), "PROCESS", "ord-2")).thenReturn(true);
        when(paymentRepository.findByOrderId("ord-2")).thenReturn(Optional.empty());
        when(accountRepository.findByCustomerIdForUpdate("cust-low")).thenReturn(Optional.of(account));

        service.handleCommand(command);

        assertThat(account.getBalance()).isEqualByComparingTo("20.00");
        ArgumentCaptor<PaymentEvent> captor = ArgumentCaptor.forClass(PaymentEvent.class);
        verify(eventPublisher).publish(eq(KafkaTopics.PAYMENT_EVENTS), eq("ord-2"), captor.capture());
        assertThat(captor.getValue().type()).isEqualTo(PaymentEvent.EventType.PAYMENT_FAILED);
        assertThat(captor.getValue().reason()).contains("Insufficient funds");
    }

    @Test
    void refundCommandCreditsAccountAndUpdatesStatusToRefunded() {
        CustomerAccount account = new CustomerAccount("cust-1", "Alice", new BigDecimal("750.00"));
        Payment captured = new Payment("ord-3", "saga-3", "cust-1", new BigDecimal("250.00"), PaymentStatus.SUCCEEDED, null);
        PaymentCommand refund = PaymentCommand.refund("ord-3", "saga-3", "cust-1", new BigDecimal("250.00"), "Order cancelled");

        when(idempotencyService.tryClaim(refund.eventId(), "REFUND", "ord-3")).thenReturn(true);
        when(paymentRepository.findByOrderId("ord-3")).thenReturn(Optional.of(captured));
        when(accountRepository.findByCustomerIdForUpdate("cust-1")).thenReturn(Optional.of(account));

        service.handleCommand(refund);

        assertThat(account.getBalance()).isEqualByComparingTo("1000.00");
        assertThat(captured.getStatus()).isEqualTo(PaymentStatus.REFUNDED);

        ArgumentCaptor<PaymentEvent> captor = ArgumentCaptor.forClass(PaymentEvent.class);
        verify(eventPublisher).publish(eq(KafkaTopics.PAYMENT_EVENTS), eq("ord-3"), captor.capture());
        assertThat(captor.getValue().type()).isEqualTo(PaymentEvent.EventType.PAYMENT_REFUNDED);
    }

    @Test
    void duplicateEventIdIsSkippedIdempotently() {
        PaymentCommand command = PaymentCommand.process("ord-4", "saga-4", "cust-1", new BigDecimal("100.00"));
        when(idempotencyService.tryClaim(command.eventId(), "PROCESS", "ord-4")).thenReturn(false);

        service.handleCommand(command);

        verify(accountRepository, never()).findByCustomerIdForUpdate(any());
        verify(eventPublisher, never()).publish(any(), any(), any());
    }

    @Test
    void businessKeyPreventsDoubleChargeOnNewEventId() {
        Payment existing = new Payment("ord-5", "saga-5", "cust-1", new BigDecimal("100.00"), PaymentStatus.SUCCEEDED, null);
        PaymentCommand retry = PaymentCommand.process("ord-5", "saga-5", "cust-1", new BigDecimal("100.00"));

        when(idempotencyService.tryClaim(retry.eventId(), "PROCESS", "ord-5")).thenReturn(true);
        when(paymentRepository.findByOrderId("ord-5")).thenReturn(Optional.of(existing));

        service.handleCommand(retry);

        verify(accountRepository, never()).findByCustomerIdForUpdate(any());
        verify(eventPublisher).publish(eq(KafkaTopics.PAYMENT_EVENTS), eq("ord-5"), any(PaymentEvent.class));
    }

    @Test
    void upsertAndMissingAccountLookupBehaveAsExpected() {
        when(accountRepository.findById("cust-new")).thenReturn(Optional.empty());
        when(accountRepository.save(any(CustomerAccount.class))).thenAnswer(inv -> inv.getArgument(0));

        CustomerAccount saved = service.upsertAccount("cust-new", new UpsertAccountRequest("Charlie", new BigDecimal("500.00")));
        assertThat(saved.getBalance()).isEqualByComparingTo("500.00");

        when(accountRepository.findById("cust-new")).thenReturn(Optional.of(saved));
        CustomerAccount updated = service.upsertAccount("cust-new", new UpsertAccountRequest("Charlie Updated", new BigDecimal("750.00")));
        assertThat(updated.getBalance()).isEqualByComparingTo("750.00");
        assertThat(service.getAccount("cust-new").getCustomerName()).isEqualTo("Charlie Updated");

        when(accountRepository.findAll()).thenReturn(java.util.List.of(updated));
        assertThat(service.listAccounts()).hasSize(1);

        when(accountRepository.findById("missing")).thenReturn(Optional.empty());
        assertThatThrownBy(() -> service.getAccount("missing")).isInstanceOf(PaymentNotFoundException.class);
        when(paymentRepository.findByOrderId("ord-missing")).thenReturn(Optional.empty());
        assertThatThrownBy(() -> service.getPaymentByOrderId("ord-missing")).isInstanceOf(PaymentNotFoundException.class);
    }

    @Test
    void handlesMissingAccountInvalidAmountAndAlreadyRefundedIdempotently() {
        PaymentCommand missingAcct = PaymentCommand.process("ord-noacct", "saga-1", "cust-404", new BigDecimal("50.00"));
        when(idempotencyService.tryClaim(missingAcct.eventId(), "PROCESS", "ord-noacct")).thenReturn(true);
        when(paymentRepository.findByOrderId("ord-noacct")).thenReturn(Optional.empty());
        when(accountRepository.findByCustomerIdForUpdate("cust-404")).thenReturn(Optional.empty());

        service.handleCommand(missingAcct);
        ArgumentCaptor<PaymentEvent> captor1 = ArgumentCaptor.forClass(PaymentEvent.class);
        verify(eventPublisher).publish(eq(KafkaTopics.PAYMENT_EVENTS), eq("ord-noacct"), captor1.capture());
        assertThat(captor1.getValue().type()).isEqualTo(PaymentEvent.EventType.PAYMENT_FAILED);

        PaymentCommand zeroAmt = PaymentCommand.process("ord-zero", "saga-2", "cust-1", BigDecimal.ZERO);
        when(idempotencyService.tryClaim(zeroAmt.eventId(), "PROCESS", "ord-zero")).thenReturn(true);
        when(paymentRepository.findByOrderId("ord-zero")).thenReturn(Optional.empty());

        service.handleCommand(zeroAmt);
        ArgumentCaptor<PaymentEvent> captor2 = ArgumentCaptor.forClass(PaymentEvent.class);
        verify(eventPublisher).publish(eq(KafkaTopics.PAYMENT_EVENTS), eq("ord-zero"), captor2.capture());
        assertThat(captor2.getValue().type()).isEqualTo(PaymentEvent.EventType.PAYMENT_FAILED);

        // Refunding an already REFUNDED payment must not double-credit account
        Payment refunded = new Payment("ord-ref2", "saga-3", "cust-1", new BigDecimal("80.00"), PaymentStatus.REFUNDED, "prior");
        PaymentCommand dupRefund = PaymentCommand.refund("ord-ref2", "saga-3", "cust-1", new BigDecimal("80.00"), "dup");
        when(idempotencyService.tryClaim(dupRefund.eventId(), "REFUND", "ord-ref2")).thenReturn(true);
        when(paymentRepository.findByOrderId("ord-ref2")).thenReturn(Optional.of(refunded));

        service.handleCommand(dupRefund);
        verify(accountRepository, never()).findByCustomerIdForUpdate("cust-1");
        verify(eventPublisher).publish(eq(KafkaTopics.PAYMENT_EVENTS), eq("ord-ref2"), any(PaymentEvent.class));
    }
}
