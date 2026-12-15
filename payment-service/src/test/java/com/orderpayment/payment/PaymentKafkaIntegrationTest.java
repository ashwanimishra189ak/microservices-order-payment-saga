package com.orderpayment.payment;

import com.orderpayment.events.EventJsonCodec;
import com.orderpayment.events.KafkaTopics;
import com.orderpayment.events.PaymentCommand;
import com.orderpayment.events.PaymentEvent;
import com.orderpayment.payment.domain.CustomerAccount;
import com.orderpayment.payment.domain.Payment;
import com.orderpayment.payment.domain.PaymentStatus;
import com.orderpayment.payment.dto.UpsertAccountRequest;
import com.orderpayment.payment.repository.CustomerAccountRepository;
import com.orderpayment.payment.repository.PaymentRepository;
import com.orderpayment.payment.service.PaymentProcessingService;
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

import java.math.BigDecimal;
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
        topics = { KafkaTopics.PAYMENT_COMMANDS, KafkaTopics.PAYMENT_EVENTS },
        bootstrapServersProperty = "spring.kafka.bootstrap-servers"
)
class PaymentKafkaIntegrationTest {

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    @Autowired
    private KafkaListenerEndpointRegistry listenerRegistry;

    @Autowired
    private PaymentProcessingService paymentService;

    @Autowired
    private CustomerAccountRepository accountRepository;

    @Autowired
    private PaymentRepository paymentRepository;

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
                embeddedKafkaBroker, "payment-it-" + UUID.randomUUID(), true);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        eventsConsumer = new DefaultKafkaConsumerFactory<>(
                props, new StringDeserializer(), new StringDeserializer()).createConsumer();
        embeddedKafkaBroker.consumeFromAnEmbeddedTopic(eventsConsumer, KafkaTopics.PAYMENT_EVENTS);
    }

    @AfterEach
    void tearDown() {
        if (eventsConsumer != null) {
            eventsConsumer.close();
        }
    }

    @Test
    void processDuplicateAndRefundOverKafka() throws Exception {
        paymentService.upsertAccount("cust-it-1", new UpsertAccountRequest("Integration User", new BigDecimal("500.00")));
        String orderId = "ord-" + UUID.randomUUID();
        String sagaId = "saga-" + UUID.randomUUID();

        PaymentCommand process = PaymentCommand.process(orderId, sagaId, "cust-it-1", new BigDecimal("150.00"));
        String json = codec.toJson(process);
        kafkaTemplate.send(KafkaTopics.PAYMENT_COMMANDS, orderId, json).get();
        kafkaTemplate.send(KafkaTopics.PAYMENT_COMMANDS, orderId, json).get();

        PaymentEvent processed = awaitEvent(orderId, PaymentEvent.EventType.PAYMENT_PROCESSED);
        assertThat(processed.amount()).isEqualByComparingTo("150.00");

        Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            CustomerAccount account = accountRepository.findById("cust-it-1").orElseThrow();
            assertThat(account.getBalance()).isEqualByComparingTo("350.00");
        });

        PaymentCommand refund = PaymentCommand.refund(orderId, sagaId, "cust-it-1", new BigDecimal("150.00"), "Order cancelled");
        kafkaTemplate.send(KafkaTopics.PAYMENT_COMMANDS, orderId, codec.toJson(refund)).get();

        PaymentEvent refunded = awaitEvent(orderId, PaymentEvent.EventType.PAYMENT_REFUNDED);
        assertThat(refunded.reason()).isEqualTo("Order cancelled");

        Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            CustomerAccount account = accountRepository.findById("cust-it-1").orElseThrow();
            Payment payment = paymentRepository.findByOrderId(orderId).orElseThrow();
            assertThat(account.getBalance()).isEqualByComparingTo("500.00");
            assertThat(payment.getStatus()).isEqualTo(PaymentStatus.REFUNDED);
        });
    }

    private PaymentEvent awaitEvent(String orderId, PaymentEvent.EventType expectedType) {
        List<PaymentEvent> matches = new ArrayList<>();
        Awaitility.await().atMost(Duration.ofSeconds(10)).until(() -> {
            ConsumerRecords<String, String> records = eventsConsumer.poll(Duration.ofMillis(200));
            for (ConsumerRecord<String, String> record : records) {
                if (orderId.equals(record.key())) {
                    PaymentEvent event = codec.fromJson(record.value(), PaymentEvent.class);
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
