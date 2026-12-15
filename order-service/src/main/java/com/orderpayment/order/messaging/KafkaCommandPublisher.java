package com.orderpayment.order.messaging;

import com.orderpayment.events.EventJsonCodec;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Publishes serialized Saga commands after the enclosing database transaction commits.
 */
@Component
public class KafkaCommandPublisher {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final EventJsonCodec eventJsonCodec;

    public KafkaCommandPublisher(KafkaTemplate<String, String> kafkaTemplate, EventJsonCodec eventJsonCodec) {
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
