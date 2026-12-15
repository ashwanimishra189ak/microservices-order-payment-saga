package com.orderpayment.order.messaging;

import com.orderpayment.events.EventJsonCodec;
import com.orderpayment.events.KafkaTopics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import tools.jackson.databind.json.JsonMapper;

@Configuration
public class KafkaConfig {

    @Bean
    public EventJsonCodec eventJsonCodec(JsonMapper jsonMapper) {
        return new EventJsonCodec(jsonMapper);
    }

    @Bean
    public NewTopic inventoryCommandsTopic() {
        return TopicBuilder.name(KafkaTopics.INVENTORY_COMMANDS).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic inventoryEventsTopic() {
        return TopicBuilder.name(KafkaTopics.INVENTORY_EVENTS).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic paymentCommandsTopic() {
        return TopicBuilder.name(KafkaTopics.PAYMENT_COMMANDS).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic paymentEventsTopic() {
        return TopicBuilder.name(KafkaTopics.PAYMENT_EVENTS).partitions(3).replicas(1).build();
    }
}
