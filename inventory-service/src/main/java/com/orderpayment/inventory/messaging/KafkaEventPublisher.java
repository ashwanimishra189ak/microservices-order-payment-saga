package com.orderpayment.inventory.messaging;

import com.orderpayment.events.EventJsonCodec;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

@Component
public class KafkaEventPublisher {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final EventJsonCodec eventJsonCodec;

    public KafkaEventPublisher(KafkaTemplate<String, String> kafkaTemplate, EventJsonCodec eventJsonCodec) {
        this.kafkaTemplate = kafkaTemplate;
        this.eventJsonCodec = eventJsonCodec;
    }

    public void publish(String topic, String key, Object payload) {
        String serialized = eventJsonCodec.toJson(payload);
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    kafkaTemplate.send(topic, key, serialized);
                }
            });
        } else {
            kafkaTemplate.send(topic, key, serialized);
        }
    }
}
