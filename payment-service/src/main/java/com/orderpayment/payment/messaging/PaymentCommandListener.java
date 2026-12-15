package com.orderpayment.payment.messaging;

import com.orderpayment.events.EventJsonCodec;
import com.orderpayment.events.KafkaTopics;
import com.orderpayment.events.PaymentCommand;
import com.orderpayment.payment.service.PaymentProcessingService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class PaymentCommandListener {

    private final PaymentProcessingService paymentService;
    private final EventJsonCodec codec;

    public PaymentCommandListener(PaymentProcessingService paymentService, EventJsonCodec codec) {
        this.paymentService = paymentService;
        this.codec = codec;
    }

    @KafkaListener(topics = KafkaTopics.PAYMENT_COMMANDS, groupId = "${spring.kafka.consumer.group-id}")
    public void onPaymentCommand(String payload) {
        PaymentCommand command = codec.fromJson(payload, PaymentCommand.class);
        paymentService.handleCommand(command);
    }
}
