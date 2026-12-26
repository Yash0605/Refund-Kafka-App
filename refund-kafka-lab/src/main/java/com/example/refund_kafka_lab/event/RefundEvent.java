package com.example.refund_kafka_lab.event;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.time.Instant;

public record RefundEvent(
        @NotBlank String eventId,
        @NotBlank String eventType,
        @NotBlank String customerId,
        @NotBlank String requestId,
        Instant occurredAt
) {
}
