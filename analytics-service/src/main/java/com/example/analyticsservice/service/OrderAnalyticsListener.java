package com.example.analyticsservice.service;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;

import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;

@Service
public class OrderAnalyticsListener {

    private static final DateTimeFormatter MINUTE_FORMAT = DateTimeFormatter.ofPattern("yyyyMMddHHmm");

    private final StringRedisTemplate redisTemplate;

    public OrderAnalyticsListener(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    @KafkaListener(
            topics = {"order_created", "order_processed", "order_failed"},
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void handleOrderEvent(String message, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        String minuteBucket = ZonedDateTime.now(ZoneOffset.UTC).format(MINUTE_FORMAT);

        // Redis integration point: increment aggregate counters for dashboards and quick visibility.
        redisTemplate.opsForValue().increment("metrics:orders_total");
        redisTemplate.opsForValue().increment("metrics:orders_per_minute:" + minuteBucket);

        switch (topic) {
            case "order_created" -> redisTemplate.opsForValue().increment("metrics:orders_created_total");
            case "order_processed" -> redisTemplate.opsForValue().increment("metrics:orders_processed_total");
            case "order_failed" -> redisTemplate.opsForValue().increment("metrics:orders_failed_total");
            default -> {
                // Keep listener resilient even if new topics are added later.
            }
        }

        redisTemplate.opsForValue().set("metrics:last_event_payload", message);
        redisTemplate.opsForValue().set("metrics:last_event_topic", topic);
    }
}
