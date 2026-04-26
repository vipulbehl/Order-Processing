package com.example.analyticsservice.events;

import java.time.Instant;
import java.util.UUID;

public class OrderProcessedEvent {

    private UUID orderId;
    private Instant processedAt;

    public UUID getOrderId() {
        return orderId;
    }

    public void setOrderId(UUID orderId) {
        this.orderId = orderId;
    }

    public Instant getProcessedAt() {
        return processedAt;
    }

    public void setProcessedAt(Instant processedAt) {
        this.processedAt = processedAt;
    }
}
