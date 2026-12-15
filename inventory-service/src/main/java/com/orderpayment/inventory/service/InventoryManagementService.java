package com.orderpayment.inventory.service;

import com.orderpayment.events.InventoryCommand;
import com.orderpayment.events.InventoryEvent;
import com.orderpayment.events.KafkaTopics;
import com.orderpayment.inventory.domain.InventoryItem;
import com.orderpayment.inventory.domain.InventoryReservation;
import com.orderpayment.inventory.domain.ReservationStatus;
import com.orderpayment.inventory.dto.UpsertInventoryRequest;
import com.orderpayment.inventory.messaging.KafkaEventPublisher;
import com.orderpayment.inventory.repository.InventoryItemRepository;
import com.orderpayment.inventory.repository.InventoryReservationRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Optional;

/**
 * Handles stock reservation and Saga compensation release commands idempotently.
 */
@Service
public class InventoryManagementService {

    private final InventoryItemRepository itemRepository;
    private final InventoryReservationRepository reservationRepository;
    private final IdempotencyService idempotencyService;
    private final KafkaEventPublisher eventPublisher;

    public InventoryManagementService(
            InventoryItemRepository itemRepository,
            InventoryReservationRepository reservationRepository,
            IdempotencyService idempotencyService,
            KafkaEventPublisher eventPublisher
    ) {
        this.itemRepository = itemRepository;
        this.reservationRepository = reservationRepository;
        this.idempotencyService = idempotencyService;
        this.eventPublisher = eventPublisher;
    }

    @Transactional
    public InventoryItem upsertItem(String productId, UpsertInventoryRequest request) {
        InventoryItem item = itemRepository.findById(productId)
                .map(existing -> {
                    existing.setProductName(request.productName());
                    existing.setAvailableQuantity(request.availableQuantity());
                    return existing;
                })
                .orElseGet(() -> new InventoryItem(productId, request.productName(), request.availableQuantity()));
        return itemRepository.save(item);
    }

    @Transactional(readOnly = true)
    public InventoryItem getItem(String productId) {
        return itemRepository.findById(productId)
                .orElseThrow(() -> new InventoryNotFoundException("Product not found: " + productId));
    }

    @Transactional(readOnly = true)
    public List<InventoryItem> listItems() {
        return itemRepository.findAll();
    }

    @Transactional(readOnly = true)
    public InventoryReservation getReservationByOrderId(String orderId) {
        return reservationRepository.findByOrderId(orderId)
                .orElseThrow(() -> new InventoryNotFoundException("Reservation not found for order: " + orderId));
    }

    @Transactional
    public void handleCommand(InventoryCommand command) {
        if (!idempotencyService.tryClaim(command.eventId(), command.type().name(), command.orderId())) {
            return;
        }

        switch (command.type()) {
            case RESERVE -> handleReserve(command);
            case RELEASE -> handleRelease(command);
        }
    }

    private void handleReserve(InventoryCommand command) {
        Optional<InventoryReservation> existingReservation = reservationRepository.findByOrderId(command.orderId());
        if (existingReservation.isPresent()) {
            InventoryReservation current = existingReservation.get();
            if (current.getStatus() == ReservationStatus.RESERVED) {
                eventPublisher.publish(
                        KafkaTopics.INVENTORY_EVENTS,
                        command.orderId(),
                        InventoryEvent.reserved(command.orderId(), command.sagaId(), command.productId(), current.getQuantity())
                );
            }
            return;
        }

        InventoryItem item = itemRepository.findByProductIdForUpdate(command.productId()).orElse(null);
        if (item == null) {
            String reason = "Product not found: " + command.productId();
            saveFailedReservation(command, reason);
            eventPublisher.publish(
                    KafkaTopics.INVENTORY_EVENTS,
                    command.orderId(),
                    InventoryEvent.reservationFailed(command.orderId(), command.sagaId(), command.productId(), command.quantity(), reason)
            );
            return;
        }

        if (!item.canReserve(command.quantity())) {
            String reason = "Insufficient stock for product " + command.productId()
                    + " (available=" + item.getAvailableQuantity() + ", requested=" + command.quantity() + ")";
            saveFailedReservation(command, reason);
            eventPublisher.publish(
                    KafkaTopics.INVENTORY_EVENTS,
                    command.orderId(),
                    InventoryEvent.reservationFailed(command.orderId(), command.sagaId(), command.productId(), command.quantity(), reason)
            );
            return;
        }

        item.reserve(command.quantity());
        itemRepository.save(item);
        reservationRepository.save(new InventoryReservation(
                command.orderId(),
                command.sagaId(),
                command.productId(),
                command.quantity(),
                ReservationStatus.RESERVED,
                null
        ));

        eventPublisher.publish(
                KafkaTopics.INVENTORY_EVENTS,
                command.orderId(),
                InventoryEvent.reserved(command.orderId(), command.sagaId(), command.productId(), command.quantity())
        );
    }

    private void handleRelease(InventoryCommand command) {
        InventoryReservation reservation = reservationRepository.findByOrderId(command.orderId()).orElse(null);
        if (reservation == null) {
            eventPublisher.publish(
                    KafkaTopics.INVENTORY_EVENTS,
                    command.orderId(),
                    InventoryEvent.released(command.orderId(), command.sagaId(), command.productId(), 0, command.reason())
            );
            return;
        }

        if (reservation.getStatus() == ReservationStatus.RESERVED) {
            itemRepository.findByProductIdForUpdate(reservation.getProductId()).ifPresent(item -> {
                item.release(reservation.getQuantity());
                itemRepository.save(item);
            });
            reservation.setStatus(ReservationStatus.RELEASED);
            reservation.setReason(command.reason());
            reservationRepository.save(reservation);
        }

        eventPublisher.publish(
                KafkaTopics.INVENTORY_EVENTS,
                command.orderId(),
                InventoryEvent.released(
                        command.orderId(),
                        command.sagaId(),
                        reservation.getProductId(),
                        reservation.getQuantity(),
                        command.reason()
                )
        );
    }

    private void saveFailedReservation(InventoryCommand command, String reason) {
        reservationRepository.save(new InventoryReservation(
                command.orderId(),
                command.sagaId(),
                command.productId(),
                command.quantity(),
                ReservationStatus.FAILED,
                reason
        ));
    }
}
