package com.orderpayment.events;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class EventJsonCodecTest {

    private final EventJsonCodec codec = new EventJsonCodec();

    @Test
    void roundTripsInventoryCommandAndEvent() {
        InventoryCommand command = InventoryCommand.reserve("ord-1", "saga-1", "SKU-100", 3);
        String json = codec.toJson(command);
        InventoryCommand parsed = codec.fromJson(json, InventoryCommand.class);

        assertThat(parsed).isEqualTo(command);
        assertThat(parsed.type()).isEqualTo(InventoryCommand.CommandType.RESERVE);

        InventoryCommand release = InventoryCommand.release("ord-1", "saga-1", "SKU-100", 3, "payment failed");
        assertThat(codec.fromJson(codec.toJson(release), InventoryCommand.class)).isEqualTo(release);

        InventoryEvent reserved = InventoryEvent.reserved("ord-1", "saga-1", "SKU-100", 3);
        assertThat(codec.fromJson(codec.toJson(reserved), InventoryEvent.class)).isEqualTo(reserved);

        InventoryEvent failed = InventoryEvent.reservationFailed("ord-1", "saga-1", "SKU-100", 3, "out of stock");
        assertThat(codec.fromJson(codec.toJson(failed), InventoryEvent.class)).isEqualTo(failed);

        InventoryEvent released = InventoryEvent.released("ord-1", "saga-1", "SKU-100", 3, "payment failed");
        assertThat(codec.fromJson(codec.toJson(released), InventoryEvent.class)).isEqualTo(released);
    }

    @Test
    void roundTripsPaymentCommandAndEvent() {
        PaymentCommand process = PaymentCommand.process("ord-2", "saga-2", "cust-1", new BigDecimal("199.50"));
        PaymentCommand parsedCommand = codec.fromJson(codec.toJson(process), PaymentCommand.class);
        assertThat(parsedCommand).isEqualTo(process);

        PaymentCommand refund = PaymentCommand.refund("ord-2", "saga-2", "cust-1", new BigDecimal("199.50"), "cancelled");
        assertThat(codec.fromJson(codec.toJson(refund), PaymentCommand.class)).isEqualTo(refund);

        PaymentEvent processed = PaymentEvent.processed("ord-2", "saga-2", "cust-1", new BigDecimal("199.50"));
        assertThat(codec.fromJson(codec.toJson(processed), PaymentEvent.class)).isEqualTo(processed);

        PaymentEvent failed = PaymentEvent.failed("ord-2", "saga-2", "cust-1", new BigDecimal("199.50"), "insufficient funds");
        assertThat(codec.fromJson(codec.toJson(failed), PaymentEvent.class)).isEqualTo(failed);

        PaymentEvent refunded = PaymentEvent.refunded("ord-2", "saga-2", "cust-1", new BigDecimal("199.50"), "cancelled");
        assertThat(codec.fromJson(codec.toJson(refunded), PaymentEvent.class)).isEqualTo(refunded);
    }

    @Test
    void throwsReadableErrorOnInvalidJson() {
        assertThatThrownBy(() -> codec.fromJson("{not-json", InventoryCommand.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("InventoryCommand");
    }
}
