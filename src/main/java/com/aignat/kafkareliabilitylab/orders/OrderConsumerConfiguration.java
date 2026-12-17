package com.aignat.kafkareliabilitylab.orders;

import java.time.Instant;
import java.util.Objects;
import java.util.function.Consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;

@Configuration(proxyBeanMethods = false)
public class OrderConsumerConfiguration {

    private static final Logger log = LoggerFactory.getLogger(OrderConsumerConfiguration.class);

    @Bean
    Consumer<Message<OrderEvent>> processOrder() {
        return message -> {
            OrderEvent event = message.getPayload();
            log.info(
                    "order_received eventId={} orderId={} topic={} partition={} offset={} key={} processedAt={}",
                    event.eventId(),
                    event.orderId(),
                    headerValue(message, KafkaHeaders.RECEIVED_TOPIC),
                    headerValue(message, KafkaHeaders.RECEIVED_PARTITION),
                    headerValue(message, KafkaHeaders.OFFSET),
                    headerValue(message, KafkaHeaders.RECEIVED_KEY),
                    Instant.now());
        };
    }

    private static String headerValue(Message<?> message, String headerName) {
        return Objects.toString(message.getHeaders().get(headerName), "unknown");
    }
}
