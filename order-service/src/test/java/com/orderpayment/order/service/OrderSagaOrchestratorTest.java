package com.orderpayment.order.service;

import com.orderpayment.events.InventoryCommand;
import com.orderpayment.events.InventoryEvent;
import com.orderpayment.events.KafkaTopics;
import com.orderpayment.events.PaymentCommand;
import com.orderpayment.events.PaymentEvent;
import com.orderpayment.order.domain.Order;
import com.orderpayment.order.domain.OrderStatus;
import com.orderpayment.order.dto.CreateOrderRequest;
import com.orderpayment.order.dto.OrderResponse;
import com.orderpayment.order.messaging.KafkaCommandPublisher;
import com.orderpayment.order.repository.OrderRepository;
import com.orderpayment.order.repository.SagaStepLogRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.util.Collections;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OrderSagaOrchestratorTest {

    @Mock
    private OrderRepository orderRepository;
    @Mock
    private SagaStepLogRepository sagaStepLogRepository;
    @Mock
    private IdempotencyService idempotencyService;
    @Mock
    private KafkaCommandPublisher commandPublisher;

    private OrderSagaOrchestrator orchestrator;

    @BeforeEach
    void setUp() {
        orchestrator = new OrderSagaOrchestrator(
                orderRepository,
                sagaStepLogRepository,
                idempotencyService,
                commandPublisher
        );
    }

    @Test
    void createOrderPersistsPendingOrderAndPublishesReserveInventoryCommand() {
        when(orderRepository.findByClientRequestId("req-1")).thenReturn(Optional.empty());
        when(orderRepository.saveAndFlush(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));
        when(sagaStepLogRepository.findByOrderIdOrderByIdAsc(any())).thenReturn(Collections.emptyList());

        CreateOrderRequest request = new CreateOrderRequest("cust-1", "SKU-LAPTOP", 2, new BigDecimal("500.00"), null);
        OrderResponse response = orchestrator.createOrder(request, "req-1");

        assertThat(response.status()).isEqualTo(OrderStatus.PENDING);
        assertThat(response.totalAmount()).isEqualByComparingTo("1000.00");

        ArgumentCaptor<InventoryCommand> commandCaptor = ArgumentCaptor.forClass(InventoryCommand.class);
        verify(commandPublisher).publish(eq(KafkaTopics.INVENTORY_COMMANDS), eq(response.id()), commandCaptor.capture());
        InventoryCommand sent = commandCaptor.getValue();
        assertThat(sent.type()).isEqualTo(InventoryCommand.CommandType.RESERVE);
        assertThat(sent.productId()).isEqualTo("SKU-LAPTOP");
        assertThat(sent.quantity()).isEqualTo(2);
    }

    @Test
    void createOrderReturnsExistingOrderOnDuplicateIdempotencyKey() {
        Order existing = Order.createNew("cust-1", "SKU-LAPTOP", 1, new BigDecimal("100.00"), "dup-key");
        when(orderRepository.findByClientRequestId("dup-key")).thenReturn(Optional.of(existing));
        when(sagaStepLogRepository.findByOrderIdOrderByIdAsc(existing.getId())).thenReturn(Collections.emptyList());

        OrderResponse response = orchestrator.createOrder(
                new CreateOrderRequest("cust-1", "SKU-LAPTOP", 1, new BigDecimal("100.00"), "dup-key"),
                null
        );

        assertThat(response.id()).isEqualTo(existing.getId());
        verify(orderRepository, never()).saveAndFlush(any());
        verify(commandPublisher, never()).publish(any(), any(), any());
    }

    @Test
    void handleInventoryReservedAdvancesSagaAndPublishesPaymentCommand() {
        Order order = Order.createNew("cust-1", "SKU-LAPTOP", 2, new BigDecimal("250.00"), null);
        when(idempotencyService.tryClaim(any(), eq("INVENTORY_RESERVED"), eq(order.getId()))).thenReturn(true);
        when(orderRepository.findById(order.getId())).thenReturn(Optional.of(order));

        InventoryEvent event = InventoryEvent.reserved(order.getId(), order.getSagaId(), "SKU-LAPTOP", 2);
        orchestrator.handleInventoryEvent(event);

        assertThat(order.getStatus()).isEqualTo(OrderStatus.INVENTORY_RESERVED);
        assertThat(order.isInventoryReserved()).isTrue();

        ArgumentCaptor<PaymentCommand> captor = ArgumentCaptor.forClass(PaymentCommand.class);
        verify(commandPublisher).publish(eq(KafkaTopics.PAYMENT_COMMANDS), eq(order.getId()), captor.capture());
        assertThat(captor.getValue().type()).isEqualTo(PaymentCommand.CommandType.PROCESS);
        assertThat(captor.getValue().amount()).isEqualByComparingTo("500.00");
    }

    @Test
    void handleInventoryReservationFailedCancelsOrderWithoutCompensation() {
        Order order = Order.createNew("cust-1", "SKU-LAPTOP", 50, new BigDecimal("250.00"), null);
        when(idempotencyService.tryClaim(any(), eq("INVENTORY_RESERVATION_FAILED"), eq(order.getId()))).thenReturn(true);
        when(orderRepository.findById(order.getId())).thenReturn(Optional.of(order));

        orchestrator.handleInventoryEvent(
                InventoryEvent.reservationFailed(order.getId(), order.getSagaId(), "SKU-LAPTOP", 50, "Insufficient stock")
        );

        assertThat(order.getStatus()).isEqualTo(OrderStatus.CANCELLED);
        assertThat(order.getFailureReason()).isEqualTo("Insufficient stock");
        verify(commandPublisher, never()).publish(any(), any(), any());
    }

    @Test
    void handlePaymentFailedTriggersInventoryReleaseCompensationAndRollback() {
        Order order = Order.createNew("cust-low", "SKU-LAPTOP", 1, new BigDecimal("500.00"), null);
        order.setStatus(OrderStatus.INVENTORY_RESERVED);
        order.setInventoryReserved(true);

        when(idempotencyService.tryClaim(any(), eq("PAYMENT_FAILED"), eq(order.getId()))).thenReturn(true);
        when(idempotencyService.tryClaim(any(), eq("INVENTORY_RELEASED"), eq(order.getId()))).thenReturn(true);
        when(orderRepository.findById(order.getId())).thenReturn(Optional.of(order));

        orchestrator.handlePaymentEvent(
                PaymentEvent.failed(order.getId(), order.getSagaId(), "cust-low", new BigDecimal("500.00"), "Insufficient funds")
        );

        assertThat(order.getStatus()).isEqualTo(OrderStatus.COMPENSATING);
        ArgumentCaptor<InventoryCommand> captor = ArgumentCaptor.forClass(InventoryCommand.class);
        verify(commandPublisher).publish(eq(KafkaTopics.INVENTORY_COMMANDS), eq(order.getId()), captor.capture());
        assertThat(captor.getValue().type()).isEqualTo(InventoryCommand.CommandType.RELEASE);
        assertThat(captor.getValue().reason()).isEqualTo("Insufficient funds");

        orchestrator.handleInventoryEvent(
                InventoryEvent.released(order.getId(), order.getSagaId(), "SKU-LAPTOP", 1, "Insufficient funds")
        );

        assertThat(order.getStatus()).isEqualTo(OrderStatus.ROLLED_BACK);
        assertThat(order.isInventoryReserved()).isFalse();
    }

    @Test
    void handlePaymentProcessedCompletesOrderAndCancelTriggersRefundThenRelease() {
        Order order = Order.createNew("cust-1", "SKU-LAPTOP", 1, new BigDecimal("300.00"), null);
        order.setStatus(OrderStatus.INVENTORY_RESERVED);
        order.setInventoryReserved(true);

        when(idempotencyService.tryClaim(any(), any(), eq(order.getId()))).thenReturn(true);
        when(orderRepository.findById(order.getId())).thenReturn(Optional.of(order));
        when(sagaStepLogRepository.findByOrderIdOrderByIdAsc(order.getId())).thenReturn(Collections.emptyList());

        orchestrator.handlePaymentEvent(
                PaymentEvent.processed(order.getId(), order.getSagaId(), "cust-1", new BigDecimal("300.00"))
        );
        assertThat(order.getStatus()).isEqualTo(OrderStatus.COMPLETED);
        assertThat(order.isPaymentCaptured()).isTrue();

        OrderResponse cancelled = orchestrator.cancelOrder(order.getId(), "Customer changed mind");
        assertThat(cancelled.status()).isEqualTo(OrderStatus.COMPENSATING);
        verify(commandPublisher).publish(eq(KafkaTopics.PAYMENT_COMMANDS), eq(order.getId()), any(PaymentCommand.class));

        orchestrator.handlePaymentEvent(
                PaymentEvent.refunded(order.getId(), order.getSagaId(), "cust-1", new BigDecimal("300.00"), "Customer changed mind")
        );
        assertThat(order.isPaymentCaptured()).isFalse();
        verify(commandPublisher).publish(eq(KafkaTopics.INVENTORY_COMMANDS), eq(order.getId()), any(InventoryCommand.class));

        orchestrator.handleInventoryEvent(
                InventoryEvent.released(order.getId(), order.getSagaId(), "SKU-LAPTOP", 1, "Customer changed mind")
        );
        assertThat(order.getStatus()).isEqualTo(OrderStatus.ROLLED_BACK);
    }

    @Test
    void duplicateEventsAreSkippedIdempotently() {
        InventoryEvent event = InventoryEvent.reserved("ord-dup", "saga-dup", "SKU-1", 1);
        when(idempotencyService.tryClaim(event.eventId(), "INVENTORY_RESERVED", "ord-dup")).thenReturn(false);

        orchestrator.handleInventoryEvent(event);

        verify(orderRepository, never()).findById(any());
        verify(commandPublisher, never()).publish(any(), any(), any());
    }

    @Test
    void getOrderThrowsWhenMissing() {
        when(orderRepository.findById("missing")).thenReturn(Optional.empty());

        assertThatThrownBy(() -> orchestrator.getOrder("missing"))
                .isInstanceOf(OrderNotFoundException.class);
    }

    @Test
    void cancelPendingAndReservedOrdersAndLateEventsCompensateSafely() {
        Order pending = Order.createNew("cust-1", "SKU-1", 1, new BigDecimal("50.00"), null);
        when(orderRepository.findById(pending.getId())).thenReturn(Optional.of(pending));
        when(sagaStepLogRepository.findByOrderIdOrderByIdAsc(pending.getId())).thenReturn(Collections.emptyList());

        OrderResponse cancelledPending = orchestrator.cancelOrder(pending.getId(), null);
        assertThat(cancelledPending.status()).isEqualTo(OrderStatus.CANCELLED);
        assertThat(cancelledPending.failureReason()).isEqualTo("Cancelled by customer");

        // Idempotent re-cancel returns current state without re-emitting commands
        assertThat(orchestrator.cancelOrder(pending.getId(), "again").status()).isEqualTo(OrderStatus.CANCELLED);

        // Late INVENTORY_RESERVED after cancellation must trigger release compensation
        when(idempotencyService.tryClaim(any(), eq("INVENTORY_RESERVED"), eq(pending.getId()))).thenReturn(true);
        orchestrator.handleInventoryEvent(InventoryEvent.reserved(pending.getId(), pending.getSagaId(), "SKU-1", 1));
        assertThat(pending.getStatus()).isEqualTo(OrderStatus.COMPENSATING);
        verify(commandPublisher).publish(eq(KafkaTopics.INVENTORY_COMMANDS), eq(pending.getId()), any(InventoryCommand.class));

        // Late PAYMENT_PROCESSED while COMPENSATING must trigger refund compensation
        when(idempotencyService.tryClaim(any(), eq("PAYMENT_PROCESSED"), eq(pending.getId()))).thenReturn(true);
        orchestrator.handlePaymentEvent(PaymentEvent.processed(pending.getId(), pending.getSagaId(), "cust-1", new BigDecimal("50.00")));
        verify(commandPublisher).publish(eq(KafkaTopics.PAYMENT_COMMANDS), eq(pending.getId()), any(PaymentCommand.class));

        // Cancelling an INVENTORY_RESERVED order starts compensation immediately
        Order reserved = Order.createNew("cust-2", "SKU-2", 2, new BigDecimal("30.00"), null);
        reserved.setStatus(OrderStatus.INVENTORY_RESERVED);
        reserved.setInventoryReserved(true);
        when(orderRepository.findById(reserved.getId())).thenReturn(Optional.of(reserved));
        when(sagaStepLogRepository.findByOrderIdOrderByIdAsc(reserved.getId())).thenReturn(Collections.emptyList());

        OrderResponse compensating = orchestrator.cancelOrder(reserved.getId(), "Out of window");
        assertThat(compensating.status()).isEqualTo(OrderStatus.COMPENSATING);
        verify(commandPublisher).publish(eq(KafkaTopics.INVENTORY_COMMANDS), eq(reserved.getId()), any(InventoryCommand.class));
    }

    @Test
    void listsOrdersAndIgnoresUnknownOrderEventsSafely() {
        Order order = Order.createNew("cust-9", "SKU-9", 1, new BigDecimal("10.00"), null);
        when(orderRepository.findByCustomerIdOrderByCreatedAtDesc("cust-9")).thenReturn(java.util.List.of(order));
        when(orderRepository.findAll()).thenReturn(java.util.List.of(order));
        when(sagaStepLogRepository.findByOrderIdOrderByIdAsc(order.getId())).thenReturn(Collections.emptyList());

        assertThat(orchestrator.getOrdersByCustomer("cust-9")).hasSize(1);
        assertThat(orchestrator.getOrdersByCustomer(null)).hasSize(1);

        when(idempotencyService.tryClaim(any(), any(), eq("unknown-ord"))).thenReturn(true);
        when(orderRepository.findById("unknown-ord")).thenReturn(Optional.empty());
        orchestrator.handleInventoryEvent(InventoryEvent.reserved("unknown-ord", "s", "SKU-9", 1));
        orchestrator.handlePaymentEvent(PaymentEvent.processed("unknown-ord", "s", "cust-9", BigDecimal.TEN));
        verify(commandPublisher, never()).publish(any(), eq("unknown-ord"), any());
    }
}
