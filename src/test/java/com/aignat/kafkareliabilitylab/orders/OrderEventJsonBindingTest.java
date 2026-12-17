package com.aignat.kafkareliabilitylab.orders;

import java.nio.charset.StandardCharsets;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.cloud.stream.binder.test.InputDestination;
import org.springframework.cloud.stream.binder.test.TestChannelBinderConfiguration;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageHeaders;
import org.springframework.messaging.support.GenericMessage;
import org.springframework.util.MimeTypeUtils;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(properties = {
        "spring.cloud.function.definition=processOrder",
        "spring.cloud.stream.bindings.processOrder-in-0.destination=orders",
        "spring.cloud.stream.bindings.processOrder-in-0.group=kafka-reliability-lab",
        "spring.cloud.stream.bindings.processOrder-in-0.content-type=application/json"
})
@Import(TestChannelBinderConfiguration.class)
@ExtendWith(OutputCaptureExtension.class)
class OrderEventJsonBindingTest {

    @Autowired
    private InputDestination input;

    @Test
    void convertsJsonMessageToOrderEvent(CapturedOutput output) {
        String json = """
                {
                  "eventId": "event-json-001",
                  "orderId": "order-json-001",
                  "customerId": "customer-json-001",
                  "amount": 149.99,
                  "timestamp": "2026-12-17T12:00:00Z"
                }
                """;
        Message<byte[]> message = new GenericMessage<>(
                json.getBytes(StandardCharsets.UTF_8),
                Map.of(
                        MessageHeaders.CONTENT_TYPE, MimeTypeUtils.APPLICATION_JSON,
                        KafkaHeaders.RECEIVED_TOPIC, "orders",
                        KafkaHeaders.RECEIVED_PARTITION, 1,
                        KafkaHeaders.OFFSET, 23L,
                        KafkaHeaders.RECEIVED_KEY, "order-json-001"));

        input.send(message);

        assertThat(output.getAll())
                .contains("eventId=event-json-001")
                .contains("orderId=order-json-001");
    }
}
