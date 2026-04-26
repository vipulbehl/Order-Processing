# Distributed Order Processing (Kafka + Redis + Spring Boot)

Minimal production-style event-driven system for learning Kafka, Redis, and containerized microservices.

## Services
- `order-service`: REST API + PostgreSQL + Kafka producer (`order_created`)
- `order-processor`: Kafka consumer (`order_created`) + producer (`order_processed`, `order_failed`)
- `analytics-service`: Kafka consumer (all order events) + Redis counters

## One-command startup
```bash
docker-compose up --build
```

## API Quick Test
Create an order:
```bash
curl -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{"productCode":"SKU-101","quantity":2}'
```

Fetch an order:
```bash
curl http://localhost:8080/orders/<ORDER_ID>
```

## Redis Metrics Keys
- `metrics:orders_total`
- `metrics:orders_created_total`
- `metrics:orders_processed_total`
- `metrics:orders_failed_total`
- `metrics:orders_per_minute:yyyyMMddHHmm`
