package com.aignat.kafkareliabilitylab.orders;

import java.math.BigDecimal;
import java.time.Instant;

public record OrderEvent(
        String eventId,
        String orderId,
        String customerId,
        BigDecimal amount,
        Instant timestamp) {
}
