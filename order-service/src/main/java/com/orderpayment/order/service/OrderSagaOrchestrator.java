package com.orderpayment.order.service;

import com.orderpayment.events.InventoryCommand;
import com.orderpayment.events.InventoryEvent;
import com.orderpayment.events.KafkaTopics;
import com.orderpayment.events.PaymentCommand;
import com.orderpayment.events.PaymentEvent;
import com.orderpayment.order.domain.Order;
import com.orderpayment.order.domain.OrderStatus;
import com.orderpayment.order.domain.SagaStepLog;
import com.orderpayment.order.dto.CreateOrderRequest;
import com.orderpayment.order.dto.OrderResponse;
import com.orderpayment.order.messaging.KafkaCommandPublisher;
import com.orderpayment.order.repository.OrderRepository;
import com.orderpayment.order.repository.SagaStepLogRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Optional;

/**
 * Coordinates the distributed Order Saga across inventory-service and payment-service via Kafka.
 */
@Service
public class OrderSagaOrchestrator {

    private static final Logger log = LoggerFactory.getLogger(OrderSagaOrchestrator.class);

    private final OrderRepository orderRepository;
    private final SagaStepLogRepository sagaStepLogRepository;
    private final IdempotencyService idempotencyService;
    private final KafkaCommandPublisher commandPublisher;

    public OrderSagaOrchestrator(
            OrderRepository orderRepository,
            SagaStepLogRepository sagaStepLogRepository,
            IdempotencyService idempotencyService,
            KafkaCommandPublisher commandPublisher
    ) {
        this.orderRepository = orderRepository;
        this.sagaStepLogRepository = sagaStepLogRepository;
        this.idempotencyService = idempotencyService;
        this.commandPublisher = commandPublisher;
    }

    @Transactional
    public OrderResponse createOrder(CreateOrderRequest request, String idempotencyKey) {
        String effectiveRequestId = resolveClientRequestId(idempotencyKey, request.clientRequestId());
        if (effectiveRequestId != null) {
            Optional<Order> existing = orderRepository.findByClientRequestId(effectiveRequestId);
            if (existing.isPresent()) {
                return toResponse(existing.get());
            }
        }

        Order order = Order.createNew(
                request.customerId(),
                request.productId(),
                request.quantity(),
                request.unitPrice(),
                effectiveRequestId
        );

        try {
            order = orderRepository.saveAndFlush(order);
        } catch (DataIntegrityViolationException ex) {
            if (effectiveRequestId != null) {
                return orderRepository.findByClientRequestId(effectiveRequestId)
                        .map(this::toResponse)
                        .orElseThrow(() -> ex);
            }
            throw ex;
        }

        recordStep(order, "ORDER_CREATED",
                "Created order for product=" + order.getProductId() + ", qty=" + order.getQuantity());

        commandPublisher.publish(
                KafkaTopics.INVENTORY_COMMANDS,
                order.getId(),
                InventoryCommand.reserve(order.getId(), order.getSagaId(), order.getProductId(), order.getQuantity())
        );
        return toResponse(order);
    }

    @Transactional(readOnly = true)
    public OrderResponse getOrder(String orderId) {
        Order order = orderRepository.findById(orderId)
                .orElseThrow(() -> new OrderNotFoundException(orderId));
        return toResponse(order);
    }

    @Transactional(readOnly = true)
    public List<OrderResponse> getOrdersByCustomer(String customerId) {
        List<Order> orders = (customerId == null || customerId.isBlank())
                ? orderRepository.findAll()
                : orderRepository.findByCustomerIdOrderByCreatedAtDesc(customerId);
        return orders.stream().map(this::toResponse).toList();
    }

    @Transactional
    public OrderResponse cancelOrder(String orderId, String reason) {
        Order order = orderRepository.findById(orderId)
                .orElseThrow(() -> new OrderNotFoundException(orderId));

        String effectiveReason = (reason == null || reason.isBlank()) ? "Cancelled by customer" : reason;

        switch (order.getStatus()) {
            case CANCELLED, ROLLED_BACK, COMPENSATING -> {
                return toResponse(order);
            }
            case PENDING -> {
                order.setStatus(OrderStatus.CANCELLED);
                order.setFailureReason(effectiveReason);
                orderRepository.save(order);
                recordStep(order, "ORDER_CANCELLED", effectiveReason);
            }
            case INVENTORY_RESERVED -> {
                order.setStatus(OrderStatus.COMPENSATING);
                order.setFailureReason(effectiveReason);
                orderRepository.save(order);
                recordStep(order, "COMPENSATION_STARTED", "Releasing reserved inventory: " + effectiveReason);
                publishInventoryRelease(order, effectiveReason);
            }
            case COMPLETED -> {
                order.setStatus(OrderStatus.COMPENSATING);
                order.setFailureReason(effectiveReason);
                orderRepository.save(order);
                recordStep(order, "COMPENSATION_STARTED", "Refunding payment before releasing inventory: " + effectiveReason);
                commandPublisher.publish(
                        KafkaTopics.PAYMENT_COMMANDS,
                        order.getId(),
                        PaymentCommand.refund(
                                order.getId(),
                                order.getSagaId(),
                                order.getCustomerId(),
                                order.getTotalAmount(),
                                effectiveReason
                        )
                );
            }
        }
        return toResponse(order);
    }

    @Transactional
    public void handleInventoryEvent(InventoryEvent event) {
        if (!idempotencyService.tryClaim(event.eventId(), event.type().name(), event.orderId())) {
            return;
        }

        Order order = orderRepository.findById(event.orderId()).orElse(null);
        if (order == null) {
            log.warn("Received inventory event for unknown orderId={}, eventId={}", event.orderId(), event.eventId());
            return;
        }

        switch (event.type()) {
            case INVENTORY_RESERVED -> onInventoryReserved(order);
            case INVENTORY_RESERVATION_FAILED -> onInventoryReservationFailed(order, event.reason());
            case INVENTORY_RELEASED -> onInventoryReleased(order, event.reason());
        }
    }

    @Transactional
    public void handlePaymentEvent(PaymentEvent event) {
        if (!idempotencyService.tryClaim(event.eventId(), event.type().name(), event.orderId())) {
            return;
        }

        Order order = orderRepository.findById(event.orderId()).orElse(null);
        if (order == null) {
            log.warn("Received payment event for unknown orderId={}, eventId={}", event.orderId(), event.eventId());
            return;
        }

        switch (event.type()) {
            case PAYMENT_PROCESSED -> onPaymentProcessed(order);
            case PAYMENT_FAILED -> onPaymentFailed(order, event.reason());
            case PAYMENT_REFUNDED -> onPaymentRefunded(order, event.reason());
        }
    }

    private void onInventoryReserved(Order order) {
        order.setInventoryReserved(true);
        if (order.getStatus() == OrderStatus.CANCELLED
                || order.getStatus() == OrderStatus.COMPENSATING
                || order.getStatus() == OrderStatus.ROLLED_BACK) {
            order.setStatus(OrderStatus.COMPENSATING);
            orderRepository.save(order);
            String reason = order.getFailureReason() != null ? order.getFailureReason() : "Order cancelled";
            recordStep(order, "COMPENSATING_LATE_RESERVATION", reason);
            publishInventoryRelease(order, reason);
            return;
        }

        if (order.getStatus() == OrderStatus.PENDING) {
            order.setStatus(OrderStatus.INVENTORY_RESERVED);
            orderRepository.save(order);
            recordStep(order, "INVENTORY_RESERVED", "Reserved product=" + order.getProductId());
            commandPublisher.publish(
                    KafkaTopics.PAYMENT_COMMANDS,
                    order.getId(),
                    PaymentCommand.process(order.getId(), order.getSagaId(), order.getCustomerId(), order.getTotalAmount())
            );
        }
    }

    private void onInventoryReservationFailed(Order order, String reason) {
        if (order.getStatus() == OrderStatus.PENDING) {
            order.setStatus(OrderStatus.CANCELLED);
            order.setFailureReason(reason);
            orderRepository.save(order);
            recordStep(order, "INVENTORY_RESERVATION_FAILED", reason);
        }
    }

    private void onInventoryReleased(Order order, String reason) {
        order.setInventoryReserved(false);
        if (!order.isPaymentCaptured()) {
            order.setStatus(OrderStatus.ROLLED_BACK);
            orderRepository.save(order);
            recordStep(order, "SAGA_ROLLED_BACK", "Inventory released: " + reason);
        } else {
            orderRepository.save(order);
            recordStep(order, "INVENTORY_RELEASED", reason);
        }
    }

    private void onPaymentProcessed(Order order) {
        order.setPaymentCaptured(true);
        if (order.getStatus() == OrderStatus.COMPENSATING
                || order.getStatus() == OrderStatus.CANCELLED
                || order.getStatus() == OrderStatus.ROLLED_BACK) {
            order.setStatus(OrderStatus.COMPENSATING);
            orderRepository.save(order);
            String reason = order.getFailureReason() != null ? order.getFailureReason() : "Order cancelled during payment";
            recordStep(order, "COMPENSATING_LATE_PAYMENT", reason);
            commandPublisher.publish(
                    KafkaTopics.PAYMENT_COMMANDS,
                    order.getId(),
                    PaymentCommand.refund(order.getId(), order.getSagaId(), order.getCustomerId(), order.getTotalAmount(), reason)
            );
            return;
        }

        if (order.getStatus() == OrderStatus.INVENTORY_RESERVED) {
            order.setStatus(OrderStatus.COMPLETED);
            orderRepository.save(order);
            recordStep(order, "ORDER_COMPLETED", "Payment captured for amount=" + order.getTotalAmount());
        }
    }

    private void onPaymentFailed(Order order, String reason) {
        if (order.getStatus() == OrderStatus.INVENTORY_RESERVED) {
            order.setStatus(OrderStatus.COMPENSATING);
            order.setFailureReason(reason);
            orderRepository.save(order);
            recordStep(order, "PAYMENT_FAILED", reason);
            if (order.isInventoryReserved()) {
                publishInventoryRelease(order, reason);
            } else {
                order.setStatus(OrderStatus.ROLLED_BACK);
                orderRepository.save(order);
                recordStep(order, "SAGA_ROLLED_BACK", reason);
            }
        } else if (order.getStatus() == OrderStatus.COMPENSATING && !order.isInventoryReserved()) {
            order.setStatus(OrderStatus.ROLLED_BACK);
            orderRepository.save(order);
            recordStep(order, "SAGA_ROLLED_BACK", reason);
        }
    }

    private void onPaymentRefunded(Order order, String reason) {
        order.setPaymentCaptured(false);
        recordStep(order, "PAYMENT_REFUNDED", reason);
        if (order.isInventoryReserved()) {
            orderRepository.save(order);
            publishInventoryRelease(order, reason);
        } else {
            order.setStatus(OrderStatus.ROLLED_BACK);
            orderRepository.save(order);
            recordStep(order, "SAGA_ROLLED_BACK", reason);
        }
    }

    private void publishInventoryRelease(Order order, String reason) {
        commandPublisher.publish(
                KafkaTopics.INVENTORY_COMMANDS,
                order.getId(),
                InventoryCommand.release(order.getId(), order.getSagaId(), order.getProductId(), order.getQuantity(), reason)
        );
    }

    private void recordStep(Order order, String step, String details) {
        sagaStepLogRepository.save(new SagaStepLog(order.getId(), order.getSagaId(), step, details));
    }

    private OrderResponse toResponse(Order order) {
        List<SagaStepLog> logs = sagaStepLogRepository.findByOrderIdOrderByIdAsc(order.getId());
        return OrderResponse.from(order, logs);
    }

    private static String resolveClientRequestId(String headerKey, String bodyKey) {
        if (headerKey != null && !headerKey.isBlank()) {
            return headerKey.trim();
        }
        if (bodyKey != null && !bodyKey.isBlank()) {
            return bodyKey.trim();
        }
        return null;
    }
}
