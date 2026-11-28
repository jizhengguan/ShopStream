# ShopStream - A Distributed E-Commerce Platform

Semester project for *Development of Distributed Web Applications*, University of Miskolc.

ShopStream is a small e-commerce platform built from Spring Boot microservices. Every service owns
its own data and never reads another service's database; services communicate through REST calls
and Kafka events. The whole system starts with a single `docker compose up --build`.

## Architecture

```
Client -> api-gateway :8080 -> business services (resolved through Eureka)
                                  product, order, cart, search, notification
infrastructure: discovery-server (Eureka, 8761), config-server (8888)
```

Only port **8080** (the gateway) is published to the host. Every other service, and the
infrastructure containers, stay on the internal Docker network.

## Services

| Service | Data store | Responsibility | Internal port |
|---|---|---|---|
| api-gateway | - | single entry point, routing, `X-Request-Id` | 8080 |
| discovery-server | - | Eureka registry | 8761 |
| config-server | Git-style folder `config-repo/` | central configuration | 8888 |
| product-service | MySQL (`productdb`) + Redis cache | product catalogue, stock reservation | 8080 (two instances) |
| order-service | MySQL (`orderdb`) | order placement and status | 8080 |
| cart-service | Redis | shopping cart, checkout | 8080 |
| search-service | Elasticsearch | product search | 8080 |
| notification-service | none (logs only) | one e-mail per final order status | 8080 |

## Technology stack

- Java 21, Spring Boot 4.2.0, Maven wrapper
- Spring Cloud 2026.0.0 (Eureka, Config, OpenFeign, Gateway)
- Apache Kafka 4.0.0 in KRaft mode (single broker, no ZooKeeper)
- MySQL 8.0, one container per service
- Redis 7 for the shopping cart and the product cache
- Elasticsearch 9.5.5 with the Elasticsearch Java client 9.5.6
- Docker Compose v2

## Kafka topics and events

Every message is JSON. The message key is `orderId` or `productId`, so all events of one entity
land in the same partition and keep their order. The three topic names are **not hard-coded**: they
are read from config-server (`shopstream.topics.*`), so renaming a topic is a configuration change.

| Topic | Partitions | Events | Producer | Consumers |
|---|---|---|---|---|
| `order-events` | 3 | `OrderPlaced`, `OrderConfirmed`, `OrderRejected` | order-service | product-service, notification-service |
| `inventory-events` | 3 | `StockReserved`, `StockRejected` | product-service | order-service, notification-service |
| `product-events` | 3 | `ProductCreated`, `ProductUpdated`, `ProductDeleted` | product-service | search-service |

The topics are declared in a `KafkaTopicConfig` class with `NewTopic` / `TopicBuilder`, so Spring's
`KafkaAdmin` creates them at start-up.

## Order flow

1. `POST /api/orders` stores the order with status `PENDING` and publishes `OrderPlaced`.
2. product-service reserves the stock of every line in **one database transaction** and publishes
   `StockReserved` or `StockRejected`.
3. order-service consumes `inventory-events`, sets the order to `CONFIRMED` or `REJECTED` and
   publishes the matching event on `order-events`.
4. notification-service logs exactly one `EMAIL sent for order N: ...` line per final status.

Stock reservation is **idempotent**: the `processed_orders` table stores the order ids that have
already been reserved, so a duplicated `OrderPlaced` message does not reduce the stock twice.

## Service discovery and configuration

- `discovery-server` runs Eureka. Every service registers with `prefer-ip-address: true` so the
  instances are reachable by IP inside the Docker network.
- product-service runs **two instances** (`product-service`, `product-service-2`), which is what
  makes the load balancing visible: the gateway and the Feign clients alternate between them.
- `config-server` serves the folder `config-repo/` with the `native` profile. The shared values
  (Eureka URL, Kafka bootstrap server, topic names) live in `config-repo/application.yml`, the
  rest in `config-repo/<service-name>.yml`.
- Each service only keeps `server.port`, `spring.application.name` and
  `spring.config.import: optional:configserver:http://config-server:8888` locally.

## Load balancing and the gateway

- Client-side balancing: order-service calls product-service through
  `@FeignClient(name = "product-service")` and cart-service calls order-service through
  `@FeignClient(name = "order-service")`. No host and no port appears in the code.
- Server-side balancing: `api-gateway` routes `/api/products/**`, `/api/orders/**`,
  `/api/carts/**` and `/api/search/**` to `lb://` URIs with a `StripPrefix=1` filter, so
  `/api/products/1` becomes `/products/1` on the service.
- A global `RequestIdFilter` sets `X-Request-Id` (reusing the incoming value if there is one),
  forwards it downstream, copies it into the response and logs one line per request:
  `X-Request-Id=... GET /api/products/1 -> 200 in 19 ms`.

## Shopping cart and caching

`cart-service` keeps carts in Redis as a `@RedisHash("carts")` entity keyed by `userId`.

- **Cart expiry: 24 hours (86400 seconds) of inactivity.** The period is declared with
  `@TimeToLive` on the `ttl` field of `Cart` and refreshed on every write.
  `docker exec -it redis redis-cli -a shopstream TTL "carts:1"` shows the remaining time.
- `POST /api/carts/{userId}/checkout` sends the cart to order-service. Because the order is
  confirmed asynchronously through Kafka, cart-service polls the order for up to 10 seconds and
  clears the cart only when the status became `CONFIRMED`. If the order is `REJECTED` the cart is
  kept, so the customer does not lose the basket.
- product-service caches `GET /products/{id}` in Redis with `@Cacheable`, evicts the entry with
  `@CacheEvict` when the product changes or stock is reserved, and the cache has a 60 second
  time-to-live as a safety net.

## Running the system

```
docker compose up --build
```

Wait until the MySQL, Redis and Elasticsearch containers report `healthy`, and until
`config-server` and `discovery-server` are up; the services then start by themselves.

The only URL needed after that is `http://localhost:8080`.

## REST API (all through the gateway)

```
GET    /api/products            list products
GET    /api/products/{id}       one product (cached in Redis)
POST   /api/products            create product
PUT    /api/products/{id}       update product
DELETE /api/products/{id}       delete product

POST   /api/orders              create order: {"items":[{"productId":1,"quantity":2}]}
GET    /api/orders/{id}         one order

GET    /api/carts/{userId}                    the cart (empty cart if none)
POST   /api/carts/{userId}/items              add item: {"productId":4,"quantity":1}
PUT    /api/carts/{userId}/items/{productId}  set quantity: {"quantity":3}
DELETE /api/carts/{userId}/items/{productId}  remove one item
DELETE /api/carts/{userId}                    empty the cart
POST   /api/carts/{userId}/checkout           turn the cart into an order

GET    /api/search?q=&category=&minPrice=&maxPrice=&page=&size=    product search
```

## Implementation notes

Spring Boot 4 splits its auto-configuration into separate modules, which had five consequences for
this project:

1. `spring-boot-starter-kafka` must be used instead of the bare `spring-kafka` artifact. With the
   bare artifact, `KafkaAutoConfiguration` is not on the class-path, no `KafkaTemplate` bean is
   created and the application fails at start-up.
2. The runtime uses Jackson 3 (`tools.jackson`), so the serializers are `JacksonJsonSerializer` and
   `JacksonJsonDeserializer` instead of `JsonSerializer` and `JsonDeserializer`.
3. A service without `spring-boot-starter-web` must add `spring-boot-starter-jackson` explicitly,
   otherwise JSON de-serialization fails at runtime.
4. `spring-boot-starter-data-redis` does not bring the cache abstraction. `@EnableCaching` needs
   `spring-boot-starter-cache`, otherwise the context fails with
   `No qualifying bean of type 'org.springframework.cache.CacheManager'`.
5. A service that has no web server cannot register with Eureka: the client's
   `EurekaAutoServiceRegistration` references `WebServerInitializedEvent`, which lives in the
   `spring-boot-web-server` module. notification-service therefore has `spring-boot-starter-web`.

A single-broker Kafka also needs `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1`. The default value of 3
prevents the internal `__consumer_offsets` topic from being created, and consumers never receive a
partition assignment: messages are produced successfully but never consumed.

## Project status

- [x] Step 1 - Docker: two services, one MySQL container each, environment-based configuration
- [x] Step 2 - Kafka: three topics, order/inventory events, idempotent stock reservation, notifications
- [x] Step 3 - Elasticsearch: search-service, explicit index mapping, text/category/price search
- [x] Step 4 - Redis: redis cart-service with TTL and checkout, product cache with @Cacheable/@CacheEvict
- [x] Step 5 - Spring Cloud: Eureka, config-server, gateway, Feign, two product instances
