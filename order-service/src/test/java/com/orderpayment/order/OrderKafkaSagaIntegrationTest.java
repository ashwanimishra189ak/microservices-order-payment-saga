package com.orderpayment.order;

import com.orderpayment.events.EventJsonCodec;
import com.orderpayment.events.InventoryCommand;
import com.orderpayment.events.InventoryEvent;
import com.orderpayment.events.KafkaTopics;
import com.orderpayment.events.PaymentCommand;
import com.orderpayment.events.PaymentEvent;
import com.orderpayment.order.domain.Order;
import com.orderpayment.order.domain.OrderStatus;
import com.orderpayment.order.dto.CreateOrderRequest;
import com.orderpayment.order.dto.OrderResponse;
import com.orderpayment.order.repository.OrderRepository;
import com.orderpayment.order.repository.ProcessedEventRepository;
import com.orderpayment.order.service.OrderSagaOrchestrator;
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
import org.springframework.http.MediaType;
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
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@ActiveProfiles("test")
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@EmbeddedKafka(
        partitions = 3,
        topics = {
                KafkaTopics.INVENTORY_COMMANDS,
                KafkaTopics.INVENTORY_EVENTS,
                KafkaTopics.PAYMENT_COMMANDS,
                KafkaTopics.PAYMENT_EVENTS
        },
        bootstrapServersProperty = "spring.kafka.bootstrap-servers"
)
class OrderKafkaSagaIntegrationTest {

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    @Autowired
    private KafkaListenerEndpointRegistry listenerRegistry;

    @Autowired
    private WebApplicationContext webApplicationContext;

    @Autowired
    private OrderSagaOrchestrator orchestrator;

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private ProcessedEventRepository processedEventRepository;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private EventJsonCodec codec;

    private Consumer<String, String> inventoryCommandsConsumer;
    private Consumer<String, String> paymentCommandsConsumer;
    private MockMvc mockMvc;

    @BeforeEach
    void setUp() {
        for (MessageListenerContainer container : listenerRegistry.getListenerContainers()) {
            ContainerTestUtils.waitForAssignment(container, embeddedKafkaBroker.getPartitionsPerTopic());
        }
        mockMvc = MockMvcBuilders.webAppContextSetup(webApplicationContext).build();
        inventoryCommandsConsumer = createConsumer(KafkaTopics.INVENTORY_COMMANDS);
        paymentCommandsConsumer = createConsumer(KafkaTopics.PAYMENT_COMMANDS);
    }

    @AfterEach
    void tearDown() {
        if (inventoryCommandsConsumer != null) {
            inventoryCommandsConsumer.close();
        }
        if (paymentCommandsConsumer != null) {
            paymentCommandsConsumer.close();
        }
    }

    @Test
    void happyPathSagaCompletesOrderAndSkipsDuplicateEvents() throws Exception {
        OrderResponse created = orchestrator.createOrder(
                new CreateOrderRequest("cust-int-1", "SKU-LAPTOP", 2, new BigDecimal("750.00"), null),
                "http-idem-" + UUID.randomUUID()
        );
        String orderId = created.id();

        InventoryCommand reserveCmd = awaitCommandForOrder(
                inventoryCommandsConsumer, orderId, InventoryCommand.class);
        assertThat(reserveCmd.type()).isEqualTo(InventoryCommand.CommandType.RESERVE);

        InventoryEvent reservedEvent = InventoryEvent.reserved(orderId, created.sagaId(), "SKU-LAPTOP", 2);
        String reservedJson = codec.toJson(reservedEvent);
        // Deliver identical event twice over Kafka to verify consumer idempotency
        kafkaTemplate.send(KafkaTopics.INVENTORY_EVENTS, orderId, reservedJson).get();
        kafkaTemplate.send(KafkaTopics.INVENTORY_EVENTS, orderId, reservedJson).get();

        PaymentCommand payCmd = awaitCommandForOrder(
                paymentCommandsConsumer, orderId, PaymentCommand.class);
        assertThat(payCmd.type()).isEqualTo(PaymentCommand.CommandType.PROCESS);
        assertThat(payCmd.amount()).isEqualByComparingTo("1500.00");

        // Ensure duplicate InventoryReservedEvent did NOT emit a second ProcessPaymentCommand
        List<PaymentCommand> extraPayCmds = drainMatchingCommands(paymentCommandsConsumer, orderId, PaymentCommand.class);
        assertThat(extraPayCmds).isEmpty();
        assertThat(processedEventRepository.existsById(reservedEvent.eventId())).isTrue();

        kafkaTemplate.send(
                KafkaTopics.PAYMENT_EVENTS,
                orderId,
                codec.toJson(PaymentEvent.processed(orderId, created.sagaId(), "cust-int-1", new BigDecimal("1500.00")))
        ).get();

        Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            Order order = orderRepository.findById(orderId).orElseThrow();
            assertThat(order.getStatus()).isEqualTo(OrderStatus.COMPLETED);
            assertThat(order.isPaymentCaptured()).isTrue();
        });

        mockMvc.perform(get("/api/orders/" + orderId).accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("COMPLETED"))
                .andExpect(jsonPath("$.sagaSteps.length()").value(3));
    }

    @Test
    void paymentFailureTriggersInventoryReleaseCompensationRollback() throws Exception {
        OrderResponse created = orchestrator.createOrder(
                new CreateOrderRequest("cust-low", "SKU-MONITOR", 1, new BigDecimal("400.00"), null),
                null
        );
        String orderId = created.id();

        InventoryCommand reserveCmd = awaitCommandForOrder(
                inventoryCommandsConsumer, orderId, InventoryCommand.class);
        assertThat(reserveCmd.type()).isEqualTo(InventoryCommand.CommandType.RESERVE);

        kafkaTemplate.send(
                KafkaTopics.INVENTORY_EVENTS,
                orderId,
                codec.toJson(InventoryEvent.reserved(orderId, created.sagaId(), "SKU-MONITOR", 1))
        ).get();

        awaitCommandForOrder(paymentCommandsConsumer, orderId, PaymentCommand.class);

        kafkaTemplate.send(
                KafkaTopics.PAYMENT_EVENTS,
                orderId,
                codec.toJson(PaymentEvent.failed(orderId, created.sagaId(), "cust-low", new BigDecimal("400.00"), "Insufficient balance"))
        ).get();

        InventoryCommand releaseCmd = awaitCommandForOrder(
                inventoryCommandsConsumer, orderId, InventoryCommand.class);
        assertThat(releaseCmd.type()).isEqualTo(InventoryCommand.CommandType.RELEASE);
        assertThat(releaseCmd.reason()).isEqualTo("Insufficient balance");

        kafkaTemplate.send(
                KafkaTopics.INVENTORY_EVENTS,
                orderId,
                codec.toJson(InventoryEvent.released(orderId, created.sagaId(), "SKU-MONITOR", 1, "Insufficient balance"))
        ).get();

        Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            Order order = orderRepository.findById(orderId).orElseThrow();
            assertThat(order.getStatus()).isEqualTo(OrderStatus.ROLLED_BACK);
            assertThat(order.isInventoryReserved()).isFalse();
            assertThat(order.getFailureReason()).isEqualTo("Insufficient balance");
        });
    }

    private Consumer<String, String> createConsumer(String topic) {
        Map<String, Object> props = KafkaTestUtils.consumerProps(
                embeddedKafkaBroker, "order-it-" + topic + "-" + UUID.randomUUID(), true);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(
                props, new StringDeserializer(), new StringDeserializer()).createConsumer();
        embeddedKafkaBroker.consumeFromAnEmbeddedTopic(consumer, topic);
        return consumer;
    }

    private <T> T awaitCommandForOrder(Consumer<String, String> consumer, String orderId, Class<T> type) {
        List<T> found = new ArrayList<>();
        Awaitility.await().atMost(Duration.ofSeconds(10)).until(() -> {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(200));
            for (ConsumerRecord<String, String> record : records) {
                if (orderId.equals(record.key())) {
                    found.add(codec.fromJson(record.value(), type));
                }
            }
            return !found.isEmpty();
        });
        return found.getFirst();
    }

    private <T> List<T> drainMatchingCommands(Consumer<String, String> consumer, String orderId, Class<T> type) {
        List<T> extras = new ArrayList<>();
        ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(400));
        for (ConsumerRecord<String, String> record : records) {
            if (orderId.equals(record.key())) {
                extras.add(codec.fromJson(record.value(), type));
            }
        }
        return extras;
    }
}
