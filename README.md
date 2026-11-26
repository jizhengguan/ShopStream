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
| product-service | MySQL (`productdb`) + Redis cache | product catalogue, stock reservation | 8081 |
| order-service | MySQL (`orderdb`) | order placement and status | 8082 |
| cart-service | Redis | shopping cart, checkout | 8084 |
| search-service | Elasticsearch | product search | 8083 |
| notification-service | none (logs only) | one e-mail per final order status | - |

Infrastructure in compose: `mysql-product` (3307), `mysql-order` (3308), `kafka` (9092),
`redis` (6379, password protected), `elasticsearch` (9200).

## Technology stack

- Java 21, Spring Boot 4.2.0, Maven wrapper
- Apache Kafka 4.0.0 in KRaft mode (single broker, no ZooKeeper)
- MySQL 8.0, one container per service
- Redis 7 for the shopping cart and the product cache
- Elasticsearch 9.5.5 with the Elasticsearch Java client 9.5.6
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

## Shopping cart and caching

`cart-service` keeps carts in Redis as a `@RedisHash("carts")` entity keyed by `userId`.

- **Cart expiry: 24 hours (86400 seconds) of inactivity.** The period is declared with
  `@TimeToLive` on the `ttl` field of `Cart` and refreshed on every write, so an abandoned cart
  disappears by itself. `docker exec -it redis redis-cli -a shopstream TTL "carts:1"` shows the
  remaining time.
- `POST /carts/{userId}/checkout` sends the cart to order-service. Because the order is confirmed
  asynchronously through Kafka, cart-service **polls `GET /orders/{id}`** for up to 10 seconds and
  clears the cart only when the status became `CONFIRMED`. If the order is `REJECTED` the cart is
  kept, so the customer does not lose the basket.
- product-service caches `GET /products/{id}` in Redis with `@Cacheable`. The entry is evicted with
  `@CacheEvict` when the product is updated or deleted, and when stock is reserved. The cache also
  has a 60 second time-to-live as a safety net.

## Running the system

```
docker compose up --build
```

Wait until the MySQL, Redis and Elasticsearch containers report `healthy`; the services then start
by themselves.

## REST API (current)

```
GET    /products            list products
GET    /products/{id}       one product (cached in Redis)
POST   /products            create product
PUT    /products/{id}       update product
DELETE /products/{id}       delete product

POST   /orders              create order: {"items":[{"productId":1,"quantity":2}]}
GET    /orders/{id}         one order

GET    /carts/{userId}                    the cart (empty cart if none)
POST   /carts/{userId}/items              add item: {"productId":4,"quantity":1}
PUT    /carts/{userId}/items/{productId}  set quantity: {"quantity":3}
DELETE /carts/{userId}/items/{productId}  remove one item
DELETE /carts/{userId}                    empty the cart
POST   /carts/{userId}/checkout           turn the cart into an order

GET    /search?q=&category=&minPrice=&maxPrice=&page=&size=    product search
```

`POST /orders` reads the current prices from product-service over HTTP. The URL comes from the
`PRODUCT_SERVICE_URL` environment variable, so nothing inside a container points to `localhost`.

## Implementation notes

Spring Boot 4 splits its auto-configuration into separate modules, which had four consequences for
this project:

1. `spring-boot-starter-kafka` must be used instead of the bare `spring-kafka` artifact. With the
   bare artifact, `KafkaAutoConfiguration` is not on the class-path, no `KafkaTemplate` bean is
   created and the application fails at start-up.
2. The runtime uses Jackson 3 (`tools.jackson`), so the serializers are `JacksonJsonSerializer` and
   `JacksonJsonDeserializer` instead of `JsonSerializer` and `JsonDeserializer`. The old ones
   reference `com.fasterxml.jackson.databind.JavaType` and fail with `ClassNotFoundException`.
3. A service without `spring-boot-starter-web` (for example notification-service) must add
   `spring-boot-starter-jackson` explicitly, otherwise JSON de-serialization fails at runtime.
4. `spring-boot-starter-data-redis` does not bring the cache abstraction. `@EnableCaching` in
   product-service requires `spring-boot-starter-cache` (`spring-boot-cache` module), otherwise the
   context fails with `No qualifying bean of type 'org.springframework.cache.CacheManager'`.

A single-broker Kafka also needs `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1`. The default value of 3
prevents the internal `__consumer_offsets` topic from being created, and consumers never receive a
partition assignment: messages are produced successfully but never consumed.

## Project status

- [x] Step 1 - Docker: two services, one MySQL container each, environment-based configuration
- [x] Step 2 - Kafka: three topics, order/inventory events, idempotent stock reservation, notifications
- [x] Step 3 - Elasticsearch: search-service, explicit index mapping, text/category/price search
- [x] Step 4 - Redis: redis cart-service with TTL and checkout, product cache with @Cacheable/@CacheEvict
- [ ] Step 5 - Spring Cloud: Eureka, config-server, gateway, Feign, two product instances
