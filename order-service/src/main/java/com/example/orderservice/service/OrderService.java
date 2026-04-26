package com.example.orderservice.service;

import com.example.orderservice.domain.OrderEntity;
import com.example.orderservice.dto.CreateOrderRequest;
import com.example.orderservice.dto.OrderResponse;
import com.example.orderservice.events.OrderCreatedEvent;
import com.example.orderservice.repository.OrderRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import java.util.UUID;

import static org.springframework.http.HttpStatus.NOT_FOUND;

@Service
public class OrderService {

    private final OrderRepository orderRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final String orderCreatedTopic;

    public OrderService(OrderRepository orderRepository,
                        KafkaTemplate<String, String> kafkaTemplate,
                        ObjectMapper objectMapper,
                        @Value("${app.topics.order-created}") String orderCreatedTopic) {
        this.orderRepository = orderRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.orderCreatedTopic = orderCreatedTopic;
    }

    public OrderResponse createOrder(CreateOrderRequest request) {
        OrderEntity entity = new OrderEntity();
        entity.setProductCode(request.getProductCode());
        entity.setQuantity(request.getQuantity());
        entity.setStatus("CREATED");
        OrderEntity saved = orderRepository.save(entity);

        OrderCreatedEvent event = new OrderCreatedEvent();
        event.setOrderId(saved.getId());
        event.setProductCode(saved.getProductCode());
        event.setQuantity(saved.getQuantity());
        event.setCreatedAt(saved.getCreatedAt());

        publishOrderCreated(event);

        return toResponse(saved);
    }

    public OrderResponse getOrder(UUID id) {
        OrderEntity entity = orderRepository.findById(id)
                .orElseThrow(() -> new ResponseStatusException(NOT_FOUND, "Order not found"));
        return toResponse(entity);
    }

    private void publishOrderCreated(OrderCreatedEvent event) {
        try {
            // Kafka integration point: this emits JSON to order_created for downstream services.
            String payload = objectMapper.writeValueAsString(event);
            kafkaTemplate.send(orderCreatedTopic, event.getOrderId().toString(), payload);
        } catch (JsonProcessingException ex) {
            throw new RuntimeException("Failed to serialize order_created event", ex);
        }
    }

    private OrderResponse toResponse(OrderEntity entity) {
        OrderResponse response = new OrderResponse();
        response.setId(entity.getId());
        response.setProductCode(entity.getProductCode());
        response.setQuantity(entity.getQuantity());
        response.setStatus(entity.getStatus());
        response.setCreatedAt(entity.getCreatedAt());
        return response;
    }
}
