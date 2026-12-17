package com.aignat.kafkareliabilitylab.orders;

import java.math.BigDecimal;
import java.time.Instant;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;

import static org.assertj.core.api.Assertions.assertThat;

@ExtendWith(OutputCaptureExtension.class)
class OrderConsumerConfigurationTest {

    private final OrderConsumerConfiguration configuration = new OrderConsumerConfiguration();

    @Test
    void logsOrderAndKafkaMetadata(CapturedOutput output) {
        OrderEvent event = new OrderEvent(
                "event-unit-001",
                "order-unit-001",
                "customer-unit-001",
                new BigDecimal("19.95"),
                Instant.parse("2026-12-17T12:00:00Z"));
        Message<OrderEvent> message = MessageBuilder.withPayload(event)
                .setHeader(KafkaHeaders.RECEIVED_TOPIC, "orders")
                .setHeader(KafkaHeaders.RECEIVED_PARTITION, 2)
                .setHeader(KafkaHeaders.OFFSET, 17L)
                .setHeader(KafkaHeaders.RECEIVED_KEY, "order-unit-001")
                .build();

        configuration.processOrder().accept(message);

        assertThat(output.getAll())
                .contains("order_received")
                .contains("eventId=event-unit-001")
                .contains("orderId=order-unit-001")
                .contains("topic=orders")
                .contains("partition=2")
                .contains("offset=17")
                .contains("key=order-unit-001")
                .contains("processedAt=");
    }
}
