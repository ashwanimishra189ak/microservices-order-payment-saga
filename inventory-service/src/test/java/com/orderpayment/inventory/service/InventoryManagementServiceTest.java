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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class InventoryManagementServiceTest {

    @Mock
    private InventoryItemRepository itemRepository;
    @Mock
    private InventoryReservationRepository reservationRepository;
    @Mock
    private IdempotencyService idempotencyService;
    @Mock
    private KafkaEventPublisher eventPublisher;

    private InventoryManagementService service;

    @BeforeEach
    void setUp() {
        service = new InventoryManagementService(itemRepository, reservationRepository, idempotencyService, eventPublisher);
    }

    @Test
    void reserveCommandDeductsAvailableStockAndPublishesReservedEvent() {
        InventoryItem laptop = new InventoryItem("SKU-LAPTOP", "Laptop", 10);
        InventoryCommand command = InventoryCommand.reserve("ord-1", "saga-1", "SKU-LAPTOP", 3);

        when(idempotencyService.tryClaim(command.eventId(), "RESERVE", "ord-1")).thenReturn(true);
        when(reservationRepository.findByOrderId("ord-1")).thenReturn(Optional.empty());
        when(itemRepository.findByProductIdForUpdate("SKU-LAPTOP")).thenReturn(Optional.of(laptop));

        service.handleCommand(command);

        assertThat(laptop.getAvailableQuantity()).isEqualTo(7);
        assertThat(laptop.getReservedQuantity()).isEqualTo(3);
        verify(reservationRepository).save(any(InventoryReservation.class));

        ArgumentCaptor<InventoryEvent> captor = ArgumentCaptor.forClass(InventoryEvent.class);
        verify(eventPublisher).publish(eq(KafkaTopics.INVENTORY_EVENTS), eq("ord-1"), captor.capture());
        assertThat(captor.getValue().type()).isEqualTo(InventoryEvent.EventType.INVENTORY_RESERVED);
    }

    @Test
    void reserveCommandFailsGracefullyWhenInsufficientStock() {
        InventoryItem laptop = new InventoryItem("SKU-LAPTOP", "Laptop", 1);
        InventoryCommand command = InventoryCommand.reserve("ord-2", "saga-2", "SKU-LAPTOP", 5);

        when(idempotencyService.tryClaim(command.eventId(), "RESERVE", "ord-2")).thenReturn(true);
        when(reservationRepository.findByOrderId("ord-2")).thenReturn(Optional.empty());
        when(itemRepository.findByProductIdForUpdate("SKU-LAPTOP")).thenReturn(Optional.of(laptop));

        service.handleCommand(command);

        assertThat(laptop.getAvailableQuantity()).isEqualTo(1);
        ArgumentCaptor<InventoryEvent> captor = ArgumentCaptor.forClass(InventoryEvent.class);
        verify(eventPublisher).publish(eq(KafkaTopics.INVENTORY_EVENTS), eq("ord-2"), captor.capture());
        assertThat(captor.getValue().type()).isEqualTo(InventoryEvent.EventType.INVENTORY_RESERVATION_FAILED);
        assertThat(captor.getValue().reason()).contains("Insufficient stock");
    }

    @Test
    void releaseCommandRestoresStockAndMarksReservationReleased() {
        InventoryItem laptop = new InventoryItem("SKU-LAPTOP", "Laptop", 7);
        laptop.reserve(3); // available=4, reserved=3
        InventoryReservation reservation = new InventoryReservation(
                "ord-3", "saga-3", "SKU-LAPTOP", 3, ReservationStatus.RESERVED, null);
        InventoryCommand release = InventoryCommand.release("ord-3", "saga-3", "SKU-LAPTOP", 3, "payment failed");

        when(idempotencyService.tryClaim(release.eventId(), "RELEASE", "ord-3")).thenReturn(true);
        when(reservationRepository.findByOrderId("ord-3")).thenReturn(Optional.of(reservation));
        when(itemRepository.findByProductIdForUpdate("SKU-LAPTOP")).thenReturn(Optional.of(laptop));

        service.handleCommand(release);

        assertThat(laptop.getAvailableQuantity()).isEqualTo(7);
        assertThat(laptop.getReservedQuantity()).isEqualTo(0);
        assertThat(reservation.getStatus()).isEqualTo(ReservationStatus.RELEASED);

        ArgumentCaptor<InventoryEvent> captor = ArgumentCaptor.forClass(InventoryEvent.class);
        verify(eventPublisher).publish(eq(KafkaTopics.INVENTORY_EVENTS), eq("ord-3"), captor.capture());
        assertThat(captor.getValue().type()).isEqualTo(InventoryEvent.EventType.INVENTORY_RELEASED);
    }

    @Test
    void duplicateCommandIsIgnoredIdempotently() {
        InventoryCommand command = InventoryCommand.reserve("ord-4", "saga-4", "SKU-LAPTOP", 2);
        when(idempotencyService.tryClaim(command.eventId(), "RESERVE", "ord-4")).thenReturn(false);

        service.handleCommand(command);

        verify(itemRepository, never()).findByProductIdForUpdate(any());
        verify(eventPublisher, never()).publish(any(), any(), any());
    }

    @Test
    void businessKeyPreventsDoubleReservationEvenWithNewEventId() {
        InventoryReservation existing = new InventoryReservation(
                "ord-5", "saga-5", "SKU-LAPTOP", 2, ReservationStatus.RESERVED, null);
        InventoryCommand retryWithNewEventId = InventoryCommand.reserve("ord-5", "saga-5", "SKU-LAPTOP", 2);

        when(idempotencyService.tryClaim(retryWithNewEventId.eventId(), "RESERVE", "ord-5")).thenReturn(true);
        when(reservationRepository.findByOrderId("ord-5")).thenReturn(Optional.of(existing));

        service.handleCommand(retryWithNewEventId);

        verify(itemRepository, never()).findByProductIdForUpdate(any());
        verify(eventPublisher).publish(eq(KafkaTopics.INVENTORY_EVENTS), eq("ord-5"), any(InventoryEvent.class));
    }

    @Test
    void upsertAndMissingLookupBehaveAsExpected() {
        when(itemRepository.findById("SKU-NEW")).thenReturn(Optional.empty());
        when(itemRepository.save(any(InventoryItem.class))).thenAnswer(inv -> inv.getArgument(0));

        InventoryItem created = service.upsertItem("SKU-NEW", new UpsertInventoryRequest("USB-C Hub", 15));
        assertThat(created.getAvailableQuantity()).isEqualTo(15);

        when(itemRepository.findById("SKU-NEW")).thenReturn(Optional.of(created));
        InventoryItem updated = service.upsertItem("SKU-NEW", new UpsertInventoryRequest("USB-C Hub Pro", 30));
        assertThat(updated.getAvailableQuantity()).isEqualTo(30);
        assertThat(service.getItem("SKU-NEW").getProductName()).isEqualTo("USB-C Hub Pro");

        when(itemRepository.findAll()).thenReturn(java.util.List.of(updated));
        assertThat(service.listItems()).hasSize(1);

        when(itemRepository.findById("MISSING")).thenReturn(Optional.empty());
        assertThatThrownBy(() -> service.getItem("MISSING")).isInstanceOf(InventoryNotFoundException.class);
        when(reservationRepository.findByOrderId("ord-none")).thenReturn(Optional.empty());
        assertThatThrownBy(() -> service.getReservationByOrderId("ord-none")).isInstanceOf(InventoryNotFoundException.class);
    }

    @Test
    void missingProductReserveAndAlreadyReleasedCompensationAreHandledCleanly() {
        InventoryCommand missingSkuCmd = InventoryCommand.reserve("ord-miss", "saga-miss", "SKU-404", 1);
        when(idempotencyService.tryClaim(missingSkuCmd.eventId(), "RESERVE", "ord-miss")).thenReturn(true);
        when(reservationRepository.findByOrderId("ord-miss")).thenReturn(Optional.empty());
        when(itemRepository.findByProductIdForUpdate("SKU-404")).thenReturn(Optional.empty());

        service.handleCommand(missingSkuCmd);

        ArgumentCaptor<InventoryEvent> failedCaptor = ArgumentCaptor.forClass(InventoryEvent.class);
        verify(eventPublisher).publish(eq(KafkaTopics.INVENTORY_EVENTS), eq("ord-miss"), failedCaptor.capture());
        assertThat(failedCaptor.getValue().type()).isEqualTo(InventoryEvent.EventType.INVENTORY_RESERVATION_FAILED);

        // Releasing an already RELEASED reservation does not double-increment stock
        InventoryReservation releasedRes = new InventoryReservation(
                "ord-rel", "saga-rel", "SKU-LAPTOP", 2, ReservationStatus.RELEASED, "done");
        InventoryCommand duplicateRelease = InventoryCommand.release("ord-rel", "saga-rel", "SKU-LAPTOP", 2, "retry");
        when(idempotencyService.tryClaim(duplicateRelease.eventId(), "RELEASE", "ord-rel")).thenReturn(true);
        when(reservationRepository.findByOrderId("ord-rel")).thenReturn(Optional.of(releasedRes));

        service.handleCommand(duplicateRelease);
        verify(itemRepository, never()).findByProductIdForUpdate("SKU-LAPTOP");

        // Releasing an unknown reservation still emits INVENTORY_RELEASED so Saga terminates cleanly
        InventoryCommand missingRelease = InventoryCommand.release("ord-unknown", "saga-u", "SKU-1", 1, "cancel");
        when(idempotencyService.tryClaim(missingRelease.eventId(), "RELEASE", "ord-unknown")).thenReturn(true);
        when(reservationRepository.findByOrderId("ord-unknown")).thenReturn(Optional.empty());

        service.handleCommand(missingRelease);
        verify(eventPublisher).publish(eq(KafkaTopics.INVENTORY_EVENTS), eq("ord-unknown"), any(InventoryEvent.class));
    }
}
