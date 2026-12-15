package com.orderpayment.order.messaging;

import com.orderpayment.events.EventJsonCodec;
import com.orderpayment.events.InventoryEvent;
import com.orderpayment.events.KafkaTopics;
import com.orderpayment.events.PaymentEvent;
import com.orderpayment.order.service.OrderSagaOrchestrator;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class OrderEventListener {

    private final OrderSagaOrchestrator orchestrator;
    private final EventJsonCodec codec;

    public OrderEventListener(OrderSagaOrchestrator orchestrator, EventJsonCodec codec) {
        this.orchestrator = orchestrator;
        this.codec = codec;
    }

    @KafkaListener(topics = KafkaTopics.INVENTORY_EVENTS, groupId = "${spring.kafka.consumer.group-id}")
    public void onInventoryEvent(String payload) {
        InventoryEvent event = codec.fromJson(payload, InventoryEvent.class);
        orchestrator.handleInventoryEvent(event);
    }

    @KafkaListener(topics = KafkaTopics.PAYMENT_EVENTS, groupId = "${spring.kafka.consumer.group-id}")
    public void onPaymentEvent(String payload) {
        PaymentEvent event = codec.fromJson(payload, PaymentEvent.class);
        orchestrator.handlePaymentEvent(event);
    }
}
