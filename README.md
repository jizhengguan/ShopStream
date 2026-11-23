# ShopStream - A Distributed E-Commerce Platform

Semester project for *Development of Distributed Web Applications*, University of Miskolc.

ShopStream is a small e-commerce platform built from Spring Boot microservices. Every service owns
its own data and never reads another service's database; services communicate through REST calls
and Kafka events. The whole system starts with a single `docker compose up --build`.

## Architecture

```
Client -> api-gateway -> business services        (planned for Step 5)

business services:     product, order, cart, search, notification
infrastructure:        discovery-server (Eureka), config-server, api-gateway
```

## Services

| Service | Data store | Responsibility | Host port |
|---|---|---|---|
| product-service | MySQL (`productdb`) | product catalogue, stock reservation | 8081 |
| order-service | MySQL (`orderdb`) | order placement and status | 8082 |
| notification-service | none (logs only) | one e-mail per final order status | - |
| cart-service | Redis | shopping cart, checkout | planned |
| search-service | Elasticsearch | product search | planned |

Development infrastructure: `mysql-product` (3307), `mysql-order` (3308), `kafka` (9092).

## Technology stack

- Java 21, Spring Boot 4.2.0, Maven wrapper
- Apache Kafka 4.0.0 in KRaft mode (single broker, no ZooKeeper)
- MySQL 8.0, one container per service
- Docker Compose v2

## Kafka topics and events

Every message is JSON. The message key is `orderId` or `productId`, so all events of one entity
land in the same partition and keep their order.

| Topic | Partitions | Events | Producer | Consumers |
|---|---|---|---|---|
| `order-events` | 3 | `OrderPlaced`, `OrderConfirmed`, `OrderRejected` | order-service | product-service, notification-service |
| `inventory-events` | 3 | `StockReserved`, `StockRejected` | product-service | order-service, notification-service |
| `product-events` | 3 | `ProductCreated`, `ProductUpdated`, `ProductDeleted` | product-service | search-service |

The topics are declared in a `KafkaTopicConfig` class with `NewTopic` / `TopicBuilder`, so Spring's
`KafkaAdmin` creates them at start-up and no manual `kafka-topics.sh` call is needed.

## Order flow

1. `POST /orders` stores the order with status `PENDING` and publishes `OrderPlaced`.
2. product-service reserves the stock of every line in **one database transaction** and publishes
   `StockReserved` or `StockRejected`.
3. order-service consumes `inventory-events`, sets the order to `CONFIRMED` or `REJECTED` and
   publishes the matching event on `order-events`.
4. notification-service logs exactly one `EMAIL sent for order N: ...` line per final status.

Stock reservation is **idempotent**: the `processed_orders` table stores the order ids that have
already been reserved, so a duplicated `OrderPlaced` message does not reduce the stock twice.

## Running the system

```
docker compose up --build
```

Wait until both MySQL containers report `healthy`; the services then start by themselves.

## REST API (current)

```
GET    /products            list products
GET    /products/{id}       one product
POST   /products            create product
PUT    /products/{id}       update product
DELETE /products/{id}       delete product

POST   /orders              create order: {"items":[{"productId":1,"quantity":2}]}
GET    /orders/{id}         one order
```

`POST /orders` reads the current prices from product-service over HTTP. The URL comes from the
`PRODUCT_SERVICE_URL` environment variable, so nothing inside a container points to `localhost`.

## Implementation notes

Spring Boot 4 splits its auto-configuration into separate modules, which had three consequences
for this project:

1. `spring-boot-starter-kafka` must be used instead of the bare `spring-kafka` artifact. With the
   bare artifact, `KafkaAutoConfiguration` is not on the class-path, no `KafkaTemplate` bean is
   created and the application fails at start-up.
2. The runtime uses Jackson 3 (`tools.jackson`), so the serializers are `JacksonJsonSerializer`
   and `JacksonJsonDeserializer` instead of `JsonSerializer` and `JsonDeserializer`. The old ones
   reference `com.fasterxml.jackson.databind.JavaType` and fail with `ClassNotFoundException`.
3. A service without `spring-boot-starter-web` (for example notification-service) must add
   `spring-boot-starter-jackson` explicitly, otherwise JSON de-serialization fails at runtime.

A single-broker Kafka also needs `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1`. The default value of 3
prevents the internal `__consumer_offsets` topic from being created, and consumers never receive a
partition assignment: messages are produced successfully but never consumed.

## Project status

- [x] Step 1 - Docker: two services, one MySQL container each, environment-based configuration
- [x] Step 2 - Kafka: three topics, order/inventory events, idempotent stock reservation, notifications
- [ ] Step 3 - Elasticsearch: search-service and the `products` index
- [ ] Step 4 - Redis: cart-service and product caching
- [ ] Step 5 - Spring Cloud: Eureka, config-server, gateway, Feign, two product instances
