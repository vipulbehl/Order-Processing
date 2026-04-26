package com.example.orderprocessor.service;

import com.example.orderprocessor.events.OrderCreatedEvent;
import com.example.orderprocessor.events.OrderFailedEvent;
import com.example.orderprocessor.events.OrderProcessedEvent;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.concurrent.ThreadLocalRandom;

@Service
public class OrderEventProcessor {

    private final ObjectMapper objectMapper;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final String orderProcessedTopic;
    private final String orderFailedTopic;

    public OrderEventProcessor(ObjectMapper objectMapper,
                               KafkaTemplate<String, String> kafkaTemplate,
                               @Value("${app.topics.order-processed}") String orderProcessedTopic,
                               @Value("${app.topics.order-failed}") String orderFailedTopic) {
        this.objectMapper = objectMapper;
        this.kafkaTemplate = kafkaTemplate;
        this.orderProcessedTopic = orderProcessedTopic;
        this.orderFailedTopic = orderFailedTopic;
    }

    @KafkaListener(topics = "${app.topics.order-created}", containerFactory = "kafkaListenerContainerFactory")
    public void handleOrderCreated(String message) {
        try {
            // Kafka integration point: consume raw JSON payload from order_created topic.
            OrderCreatedEvent event = objectMapper.readValue(message, OrderCreatedEvent.class);
            simulateProcessing();

            boolean succeeded = ThreadLocalRandom.current().nextInt(10) < 8;
            if (succeeded) {
                publishProcessed(event);
            } else {
                publishFailed(event, "Simulated processing error");
            }
        } catch (Exception ex) {
            throw new RuntimeException("Failed to process order_created event", ex);
        }
    }

    private void publishProcessed(OrderCreatedEvent input) throws JsonProcessingException {
        OrderProcessedEvent event = new OrderProcessedEvent();
        event.setOrderId(input.getOrderId());
        event.setProcessedAt(Instant.now());

        String payload = objectMapper.writeValueAsString(event);
        kafkaTemplate.send(orderProcessedTopic, event.getOrderId().toString(), payload);
    }

    private void publishFailed(OrderCreatedEvent input, String reason) throws JsonProcessingException {
        OrderFailedEvent event = new OrderFailedEvent();
        event.setOrderId(input.getOrderId());
        event.setReason(reason);
        event.setFailedAt(Instant.now());

        String payload = objectMapper.writeValueAsString(event);
        kafkaTemplate.send(orderFailedTopic, event.getOrderId().toString(), payload);
    }

    private void simulateProcessing() {
        try {
            Thread.sleep(500);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while simulating processing", ex);
        }
    }
}
