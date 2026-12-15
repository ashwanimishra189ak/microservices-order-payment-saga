package com.orderpayment.inventory;

import com.orderpayment.events.EventJsonCodec;
import com.orderpayment.events.InventoryCommand;
import com.orderpayment.events.InventoryEvent;
import com.orderpayment.events.KafkaTopics;
import com.orderpayment.inventory.domain.InventoryItem;
import com.orderpayment.inventory.domain.InventoryReservation;
import com.orderpayment.inventory.domain.ReservationStatus;
import com.orderpayment.inventory.dto.UpsertInventoryRequest;
import com.orderpayment.inventory.repository.InventoryItemRepository;
import com.orderpayment.inventory.repository.InventoryReservationRepository;
import com.orderpayment.inventory.service.InventoryManagementService;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@ActiveProfiles("test")
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@EmbeddedKafka(
        partitions = 3,
        topics = { KafkaTopics.INVENTORY_COMMANDS, KafkaTopics.INVENTORY_EVENTS },
        bootstrapServersProperty = "spring.kafka.bootstrap-servers"
)
class InventoryKafkaIntegrationTest {

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    @Autowired
    private KafkaListenerEndpointRegistry listenerRegistry;

    @Autowired
    private InventoryManagementService inventoryService;

    @Autowired
    private InventoryItemRepository itemRepository;

    @Autowired
    private InventoryReservationRepository reservationRepository;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private EventJsonCodec codec;

    private Consumer<String, String> eventsConsumer;

    @BeforeEach
    void setUp() {
        for (MessageListenerContainer container : listenerRegistry.getListenerContainers()) {
            ContainerTestUtils.waitForAssignment(container, embeddedKafkaBroker.getPartitionsPerTopic());
        }
        Map<String, Object> props = KafkaTestUtils.consumerProps(
                embeddedKafkaBroker, "inventory-it-" + UUID.randomUUID(), true);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        eventsConsumer = new DefaultKafkaConsumerFactory<>(
                props, new StringDeserializer(), new StringDeserializer()).createConsumer();
        embeddedKafkaBroker.consumeFromAnEmbeddedTopic(eventsConsumer, KafkaTopics.INVENTORY_EVENTS);
    }

    @AfterEach
    void tearDown() {
        if (eventsConsumer != null) {
            eventsConsumer.close();
        }
    }

    @Test
    void reserveDuplicateAndCompensateOverKafka() throws Exception {
        inventoryService.upsertItem("SKU-IT-1", new UpsertInventoryRequest("Test Laptop", 10));
        String orderId = "ord-" + UUID.randomUUID();
        String sagaId = "saga-" + UUID.randomUUID();

        InventoryCommand reserve = InventoryCommand.reserve(orderId, sagaId, "SKU-IT-1", 4);
        String reserveJson = codec.toJson(reserve);
        kafkaTemplate.send(KafkaTopics.INVENTORY_COMMANDS, orderId, reserveJson).get();
        kafkaTemplate.send(KafkaTopics.INVENTORY_COMMANDS, orderId, reserveJson).get();

        InventoryEvent reserved = awaitEvent(orderId, InventoryEvent.EventType.INVENTORY_RESERVED);
        assertThat(reserved.quantity()).isEqualTo(4);

        // Give any potential duplicate delivery a brief window and assert stock deducted only once
        Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            InventoryItem item = itemRepository.findById("SKU-IT-1").orElseThrow();
            assertThat(item.getAvailableQuantity()).isEqualTo(6);
            assertThat(item.getReservedQuantity()).isEqualTo(4);
        });

        InventoryCommand release = InventoryCommand.release(orderId, sagaId, "SKU-IT-1", 4, "Payment failed");
        kafkaTemplate.send(KafkaTopics.INVENTORY_COMMANDS, orderId, codec.toJson(release)).get();

        InventoryEvent released = awaitEvent(orderId, InventoryEvent.EventType.INVENTORY_RELEASED);
        assertThat(released.reason()).isEqualTo("Payment failed");

        Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            InventoryItem item = itemRepository.findById("SKU-IT-1").orElseThrow();
            InventoryReservation reservation = reservationRepository.findByOrderId(orderId).orElseThrow();
            assertThat(item.getAvailableQuantity()).isEqualTo(10);
            assertThat(item.getReservedQuantity()).isEqualTo(0);
            assertThat(reservation.getStatus()).isEqualTo(ReservationStatus.RELEASED);
        });
    }

    private InventoryEvent awaitEvent(String orderId, InventoryEvent.EventType expectedType) {
        List<InventoryEvent> matches = new ArrayList<>();
        Awaitility.await().atMost(Duration.ofSeconds(10)).until(() -> {
            ConsumerRecords<String, String> records = eventsConsumer.poll(Duration.ofMillis(200));
            for (ConsumerRecord<String, String> record : records) {
                if (orderId.equals(record.key())) {
                    InventoryEvent event = codec.fromJson(record.value(), InventoryEvent.class);
                    if (event.type() == expectedType) {
                        matches.add(event);
                    }
                }
            }
            return !matches.isEmpty();
        });
        return matches.getFirst();
    }
}
