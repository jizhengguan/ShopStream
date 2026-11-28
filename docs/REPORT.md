# ShopStream - Design Report

**Course:** Development of Distributed Web Applications
**Author:** Guan Jizheng
**Repository:** https://github.com/<your-account>/ShopStream
**System:** Spring Boot 4.2.0 / Java 21 / Spring Cloud 2026.0.0 / Kafka 4.0 / MySQL 8 / Redis 7 / Elasticsearch 9.5

---

## 1. Introduction

ShopStream is a small e-commerce platform built as a set of independent Spring Boot
microservices. Every service owns its data, and no service reads another service's database. The
services communicate in two ways: synchronous REST calls (client side through OpenFeign, external
clients through the API gateway) and asynchronous Kafka events.

The whole system is described by one `docker-compose.yml` and starts with a single
`docker compose up --build`. After start-up the only address a client needs is
`http://localhost:8080`, the API gateway.

### 1.1 Architecture

```
                          +---------------------+
        client  ------>   |    api-gateway      |  :8080  (only published port)
                          |  Spring Cloud       |
                          |  Gateway (WebFlux)  |
                          +----------+----------+
                                     |  lb:// + StripPrefix
          +-------------+------------+-------------+-------------+
          |             |                          |             |
     product-service  order-service          cart-service   search-service
      (2 instances)     (MySQL)                (Redis)     (Elasticsearch)
          |               |                       |
          +-------+-------+-------- Kafka --------+----+
                                                      |
                                            notification-service
                                          discovery-server (Eureka, 8761)
                                          config-server    (config-repo, 8888)
```

### 1.2 Services

| Service | Data | Responsibility |
|---|---|---|
| `api-gateway` | - | single entry point, path routing, `X-Request-Id` filter |
| `discovery-server` | - | Eureka registry, port 8761 |
| `config-server` | folder `config-repo/` | central configuration, port 8888 |
| `product-service` | MySQL + Redis cache | catalogue, stock reservation, product events; **two instances** |
| `order-service` | MySQL | order placement, order status |
| `cart-service` | Redis | shopping cart with TTL, checkout |
| `search-service` | Elasticsearch | product search |
| `notification-service` | - | one e-mail per final order status |

---

## 2. Step 1 - Docker

### 2.1 What had to be done

`product-service` with a full CRUD API, `order-service` with `POST /orders` and `GET /orders/{id}`
that reads prices from product-service over HTTP, one Dockerfile per service, one MySQL container
per service, all connection settings in environment variables, and nothing pointing to
`localhost` inside a container.

### 2.2 How it is implemented

**Dockerfile** - a multi-stage build per service (`product-service/Dockerfile`):

```dockerfile
FROM eclipse-temurin:21-jdk-alpine AS builder
WORKDIR /app
COPY .mvn/ .mvn
COPY mvnw pom.xml ./
RUN --mount=type=cache,target=/root/.m2 chmod +x mvnw && ./mvnw dependency:go-offline
COPY src ./src
RUN --mount=type=cache,target=/root/.m2 ./mvnw clean package -DskipTests

FROM eclipse-temurin:21-jre-alpine
WORKDIR /app
COPY --from=builder /app/target/*.jar app.jar
ENTRYPOINT ["java", "-jar", "app.jar"]
```

The final image contains only a JRE and the fat jar. The `--mount=type=cache,target=/root/.m2`
keeps the Maven repository between builds, which turned a 12-minute rebuild into about one minute
after a `pom.xml` change.

**`docker-compose.yml`** declares two MySQL containers with a health check, two named volumes and
`depends_on: condition: service_healthy`, so a service is only started when its database answers:

```yaml
  mysql-product:
    image: mysql:8.0
    volumes:
      - product-data:/var/lib/mysql
    healthcheck:
      test: ["CMD", "mysqladmin", "ping", "-h", "localhost"]
```

**Configuration** - no service contains a host or a port. The connection settings arrive as
environment variables, for example:

```yaml
    environment:
      - SPRING_DATASOURCE_URL=jdbc:mysql://mysql-product:3306/productdb?useSSL=false&allowPublicKeyRetrieval=true
```

Spring Boot maps `SPRING_DATASOURCE_URL` onto `spring.datasource.url`; the host is the compose
service name `mysql-product`, which resolves inside the Docker network.

**CRUD** - `ProductController` implements all five operations with `@GetMapping`, `@PostMapping`,
`@PutMapping` and `@DeleteMapping`, and returns `ResponseEntity` so a missing product becomes a
404 instead of an exception.

**Price lookup** - `OrderController` calls product-service over HTTP to compute `totalPrice` on the
server. In Step 5 this call was replaced by a Feign client (`ProductClient`); the client can no
longer send a price of its own.

### 2.3 Evidence

![Containers running](screenshots/step1-01-compose-ps.png)

*Figure 1 - `docker compose ps`: the infrastructure containers report `healthy`, the services `Up`.*

### 2.4 Problems

The first build failed with `illegal character: '\ufeff'`: the Java files had been written with a
UTF-8 BOM. All files are now written without BOM (`[System.IO.File]::WriteAllText(..., UTF8Encoding(false))`)
and VS Code shows `UTF-8` (not "UTF-8 with BOM") in the status bar.

---

## 3. Step 2 - Kafka

### 3.1 What had to be done

One Kafka broker in KRaft mode, three topics with 3 partitions declared from configuration classes,
JSON events keyed by `orderId`/`productId`, `OrderPlaced` on `order-events`, stock reservation with
idempotency in product-service, `StockReserved`/`StockRejected` on `inventory-events`, the order
status updated from those events, and a notification-service that logs one e-mail per final status.

### 3.2 How it is implemented

**Topics** - `KafkaTopicConfig` declares the topics with `NewTopic` / `TopicBuilder`, so
`KafkaAdmin` creates them at start-up. No `kafka-topics.sh` call is needed:

```java
@Configuration
public class KafkaTopicConfig {

    @Value("${shopstream.topics.order-events:order-events}")
    private String orderEvents;

    @Bean
    public NewTopic orderEventsTopic() {
        return TopicBuilder.name(orderEvents).partitions(3).replicas(1).build();
    }
    // inventory-events and product-events in the same way
}
```

Three partitions and the `orderId` as the message key mean that all events of one order land in the
same partition and keep their order.

**Producer** - `OrderController` saves the order as `PENDING` and publishes `OrderPlaced`:

```java
kafkaTemplate.send(orderEventsTopic, saved.getId(),
        new OrderEvent(saved.getId(), OrderEvent.ORDER_PLACED, lines));
```

**Consumer with idempotency** - `ProductKafkaConsumer` delegates to `StockReservationService`,
which does all the work in one transaction:

```java
@CacheEvict(value = "products", allEntries = true)
@Transactional
public Result reserve(Long orderId, List<OrderEvent.Line> lines) {
    if (processedOrderRepository.existsById(orderId)) {
        return Result.DUPLICATE;               // idempotent: same order twice
    }
    for (OrderEvent.Line line : lines) {
        Product product = productRepository.findById(line.getProductId()).orElse(null);
        if (product == null || product.getStock() < line.getQuantity()) {
            return Result.REJECTED;            // nothing is deducted
        }
        product.setStock(product.getStock() - line.getQuantity());
    }
    ...
    processedOrderRepository.save(done);       // processed_orders table
    return Result.RESERVED;
}
```

The transaction gives the "all or nothing" behaviour: a multi-line order is either fully reserved
or fully rejected. The `processed_orders` table stores the ids that were already reserved, which is
the idempotency mechanism the specification asks for. The reply is published **after** the method
returns, that is after the commit, so no consumer can see an event for data that is not committed
yet.

**Status update** - `StockEventConsumer` in order-service listens to `inventory-events`, sets the
order to `CONFIRMED` or `REJECTED` and republishes the status on `order-events`:

```java
@KafkaListener(topics = "${shopstream.topics.inventory-events:inventory-events}", groupId = "order-service")
public void onStockEvent(StockEvent event) { ... }
```

**Notification** - `NotificationListener` listens on both topics with the group
`notification-service` and keeps a `ConcurrentHashMap.newKeySet()` of order ids, so the customer
receives exactly one e-mail per final status even though two topics carry the same information:

```java
private void sendEmail(Long orderId, String status) {
    if (notified.add(orderId)) {
        System.out.println("EMAIL sent for order " + orderId + ": " + status);
    }
}
```

**JSON serializers** - `JacksonJsonSerializer` / `JacksonJsonDeserializer`, because Spring Boot 4
ships Jackson 3 only (see 7.2).

### 3.3 Evidence

![OrderPlaced published](screenshots/step2-01-order-placed.png)

*Figure 2 - order-service publishes `OrderPlaced`.*

![Stock reserved](screenshots/step2-02-stock-reserved.png)

*Figure 3 - product-service assigns the partitions and reserves the stock.*

![Email log](screenshots/step2-03-email.png)

*Figure 4 - notification-service logs exactly one e-mail.*

### 3.4 Problems

Three separate problems appeared here and all three are described in section 7 (missing
`KafkaTemplate` bean, `ClassNotFoundException: com.fasterxml...JavaType`, and consumers that never
receive a partition).

---

## 4. Step 3 - Elasticsearch

### 4.1 What had to be done

A single-node Elasticsearch container without security, product events published on
`product-events`, a `products` index maintained by search-service, an explicit mapping, and a
`GET /search` endpoint with text query, optional category, optional price range and paging.

### 4.2 How it is implemented

**Container** - `elasticsearch:9.5.5` (the version that matches the 9.5.6 Java client that Spring
Boot 4.2.0 manages), security disabled, heap limited:

```yaml
    environment:
      - discovery.type=single-node
      - xpack.security.enabled=false
      - ES_JAVA_OPTS=-Xms512m -Xmx512m
```

**Explicit mapping** - `ProductDocument` describes the index with annotations, so the mapping is
created from the code and not from a dynamic guess:

```java
@Data
@Document(indexName = "products")
public class ProductDocument {

    @Id  private Long id;

    @Field(type = FieldType.Text)     private String name;
    @Field(type = FieldType.Text)     private String description;
    @Field(type = FieldType.Keyword)  private String category;
    @Field(type = FieldType.Double)   private Double price;
    @Field(type = FieldType.Integer)  private Integer stock;
}
```

`text` for the analysed fields (name, description), `keyword` for the exact-match filter
(category), `double` and `integer` for the numbers - exactly the types the task asks for.

**Staying in sync** - product-service publishes `ProductCreated`, `ProductUpdated` and
`ProductDeleted`; `ProductEventConsumer` writes or deletes the document:

```java
@KafkaListener(topics = "${shopstream.topics.product-events:product-events}", groupId = "search-service")
public void onProductEvent(ProductEvent event) {
    if (ProductEvent.PRODUCT_DELETED.equals(event.getType())) {
        repository.deleteById(event.getProductId());
    } else {
        repository.save(toDocument(event));
    }
}
```

**Search endpoint** - simple cases use a derived repository method, the combined case is built with
`ElasticsearchOperations` and a `NativeQuery`:

```java
// simple: category only
if (hasText(category) && !hasText(q) && minPrice == null && maxPrice == null) {
    Page<ProductDocument> result = repository.findByCategory(category, pageable);
    return new SearchResult(result.getTotalElements(), page, size, result.getContent());
}

// combined: text + category + price range
NativeQuery query = NativeQuery.builder()
        .withQuery(buildQuery(q, category, minPrice, maxPrice))
        .withPageable(pageable)
        .build();
SearchHits<ProductDocument> hits = operations.search(query, ProductDocument.class);
```

The boolean query is `must(multiMatch(name, description))` + `filter(term(category))` +
`filter(range(price))`. The `filter` parts do not influence the score but let Elasticsearch cache
them, which is the reason they are not `must`.

### 4.3 Evidence

![Index mapping](screenshots/step3-01-mapping.png)

*Figure 5 - the mapping that Spring Data created from `@Document` / `@Field`.*

![Search result](screenshots/step3-02-search.png)

*Figure 6 - `GET /api/search?q=laptop` returns two products, one matched on `name`, one on `description`.*

### 4.4 Problems

The index is created when the repository starts. Products that were created before search-service
existed are not in the index, so they had to be re-sent (a `PUT` on the product publishes
`ProductUpdated`, which indexes it). For a real deployment this would be a one-off re-index command.

---

## 5. Step 4 - Redis

### 5.1 What had to be done

A password protected Redis container, a cart service built on `@RedisHash("carts")` and
`CrudRepository` keyed by `userId`, a TTL, a checkout endpoint that clears the cart only when the
order is accepted, and `@Cacheable` / `@CacheEvict` on the product reads.

### 5.2 How it is implemented

**Container** - `redis:7-alpine` started with `--requirepass shopstream`; the services receive the
credentials as environment variables (`SPRING_DATA_REDIS_*`), and the compose health check uses
`redis-cli -a`.

**Cart entity** - one Redis hash per user:

```java
@Data
@NoArgsConstructor
@RedisHash("carts")
public class Cart {

    @Id  private Long userId;
    private Map<Long, Integer> items = new LinkedHashMap<>();

    @TimeToLive
    private Long ttl;          // seconds
}
```

`CartRepository extends CrudRepository<Cart, Long>`; `@RedisHash("carts")` makes the key
`carts:<userId>`, and the TTL is set on every write.

**TTL choice** - a cart lives **24 hours (86 400 s)** without activity. It is long enough for a
customer who leaves the shop and comes back the next day, and short enough that abandoned carts do
not stay in Redis forever. `docker exec -it redis redis-cli -a shopstream TTL "carts:1"` returns the
remaining seconds.

**Checkout** - the important design decision: the order is confirmed **asynchronously** through
Kafka, so the HTTP response of `POST /orders` does not tell whether the stock was reserved. The
checkout therefore polls the order for up to 10 seconds and clears the cart only on `CONFIRMED`:

```java
Long orderId = orderClient.createOrder(cart);
String status = orderClient.waitForFinalStatus(orderId, 20, 500L);

boolean cleared = "CONFIRMED".equals(status);
if (cleared) {
    cartRepository.deleteById(userId);      // only when accepted
}
return new CheckoutResult(orderId, status, cleared);
```

If the order is `REJECTED` the cart stays untouched, so the customer does not lose the basket.

**Product cache** - `ProductQueryService` is a separate bean, because a `@Cacheable` method called
from inside the same class would bypass the proxy:

```java
@Service
public class ProductQueryService {
    @Cacheable(value = "products", key = "#id", unless = "#result == null")
    public Product findById(Long id) { ... }
}
```

Eviction happens on `PUT` and `DELETE` (`@CacheEvict(value = "products", key = "#id")`) and on stock
reservation (`@CacheEvict(value = "products", allEntries = true)`), plus a 60 s time-to-live as a
safety net. `Product` implements `Serializable` because the default Redis cache uses JDK
serialization.

### 5.3 Evidence

![Cart in Redis](screenshots/step4-01-cart.png)

*Figure 7 - the cart JSON returns `ttl: 86400` and the Redis key expires.*

![Cache keys](screenshots/step4-02-cache.png)

*Figure 8 - `KEYS *` shows `products::1` after two reads of the same product; the second read did not
touch MySQL.*

### 5.4 Problems

`@EnableCaching` alone was not enough: the context failed with
`No qualifying bean of type 'org.springframework.cache.CacheManager'`. `spring-boot-starter-data-redis`
does not bring the cache abstraction in Spring Boot 4; `spring-boot-starter-cache` has to be added
(see 7.4).

---

## 6. Step 5 - Spring Cloud

### 6.1 What had to be done

Eureka with every service registered and two instances of product-service, a config-server backed by
a folder in the repository, `@FeignClient` instead of hard-coded URLs, a gateway routing
`/api/**` to `lb://` URIs with `StripPrefix`, a custom global filter that sets `X-Request-Id`, and
only the gateway port published.

### 6.2 How it is implemented

**Service discovery**

```java
@SpringBootApplication
@EnableEurekaServer
public class DiscoveryServerApplication { ... }
```

Every service has `spring-cloud-starter-netflix-eureka-client` and registers with
`eureka.instance.prefer-ip-address: true`, because inside Docker the host name of a container is not
resolvable by other containers, but the IP address on the bridge network is.

**Two instances** - `docker-compose.yml` runs the same image twice:

```yaml
  product-service-2:
    build: ./product-service
    environment:
      - SERVER_PORT=8081        # internal port, not published
```

**Central configuration** - `config-server` serves the folder `config-repo/` with the `native`
profile; the folder is mounted into the container:

```yaml
spring:
  profiles:
    active: native
  cloud:
    config:
      server:
        native:
          search-locations: file:/config-repo
```

`config-repo/application.yml` holds the values that every service shares - the Eureka URL, the Kafka
bootstrap server and the three topic names - while `config-repo/<service>.yml` holds the database,
Redis and Kafka consumer settings. A service only keeps three lines locally:

```yaml
spring:
  application:
    name: product-service
  config:
    import: optional:configserver:http://config-server:8888
```

The topic names are consumed as properties, in the listener annotations and in the `NewTopic`
beans, so renaming a topic is a configuration change:

```java
@KafkaListener(topics = "${shopstream.topics.inventory-events:inventory-events}", groupId = "order-service")
```

**Feign instead of URLs** - the two callers lost their URL configuration completely:

```java
@FeignClient(name = "product-service")
public interface ProductClient {
    @GetMapping("/products/{id}")
    ProductPrice findById(@PathVariable("id") Long id);
}

@FeignClient(name = "order-service")
public interface OrderFeignClient {
    @PostMapping("/orders")        OrderDto createOrder(@RequestBody Map<String, Object> order);
    @GetMapping("/orders/{id}")    OrderDto getOrder(@PathVariable("id") Long id);
}
```

`@EnableFeignClients` on the application class activates them. Feign asks Eureka for the instances
and Spring Cloud LoadBalancer picks one, which is why the two product instances alternate.

**Gateway** - a reactive gateway (Netty, no `spring-boot-starter-web`) with routes from the
configuration file and no Java route definitions:

```yaml
spring:
  cloud:
    gateway:
      server:
        webflux:
          routes:
            - id: products
              uri: lb://product-service
              predicates:
                - Path=/api/products/**
              filters:
                - StripPrefix=1
```

`lb://` means "ask the load balancer", `StripPrefix=1` removes `/api`, so
`/api/products/1` reaches `product-service` as `/products/1`. Note the `server.webflux` level in
the path: in Spring Cloud Gateway 5.x the routes live under `spring.cloud.gateway.server.webflux`,
the old `spring.cloud.gateway.routes` is silently ignored.

**X-Request-Id** - one global filter creates or reuses the id, forwards it and logs it:

```java
@Component
public class RequestIdFilter implements GlobalFilter, Ordered {

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        String incoming = exchange.getRequest().getHeaders().getFirst(HEADER);
        String requestId = (incoming == null || incoming.isBlank())
                ? UUID.randomUUID().toString() : incoming;

        ServerHttpRequest request = exchange.getRequest().mutate().header(HEADER, requestId).build();
        ServerWebExchange mutated = exchange.mutate().request(request).build();
        mutated.getResponse().getHeaders().set(HEADER, requestId);

        return chain.filter(mutated).doFinally(signal -> System.out.println(...));
    }

    @Override
    public int getOrder() { return Ordered.HIGHEST_PRECEDENCE; }
}
```

**One published port** - in the final `docker-compose.yml` only `api-gateway` has a `ports:` entry.
Everything else is reachable only on the Docker network, which is also why the database, Redis and
Elasticsearch containers have no published ports any more.

### 6.3 Evidence

![Eureka dashboard](screenshots/step5-01-eureka.png)

*Figure 9 - all services registered, `PRODUCT-SERVICE` with two instances.*

![Gateway response with X-Request-Id](screenshots/step5-02-gateway.png)

*Figure 10 - `GET /api/products/1` through the gateway, the response header carries `X-Request-Id`.*

![Config server](screenshots/step5-03-config.png)

*Figure 11 - `config-server` returns the database URL, the Kafka settings and the topic names.*

### 6.4 Problems

- The notification-service did not register: `ClassNotFoundException: WebServerInitializedEvent`.
  Eureka's auto-registration depends on a web server, so the service needed `spring-boot-starter-web`.
- With the configuration moved into config-server, the Eureka default became
  `http://localhost:8761/eureka/`, which inside a container is the container itself; all services
  returned 503 at the gateway until the default was changed to `http://discovery-server:8761/eureka/`.
- With two product instances the consumer group rebalances at start-up, so the first order after a
  restart may take 10-15 seconds before it becomes `CONFIRMED`.

---

## 7. Challenges and how they were solved

This section lists the problems that cost the most time. Each one is a Spring Boot 4 or
infrastructure detail that is not visible in the code.

### 7.1 `KafkaTemplate` bean could not be found

*Symptom:* the order-service stopped at start-up with
`Parameter 1 of constructor ... required a bean of type 'org.springframework.kafka.core.KafkaTemplate'`,
and port 8082 answered `ECONNREFUSED` because the container had exited.
Changing the YAML, `docker compose down`, `--no-cache` rebuilds and a manual `@Configuration`
producer did not help.

*Cause:* the project depended on `org.springframework.kafka:spring-kafka` alone. Spring Boot 4
moved the auto-configurations into separate modules; `KafkaAutoConfiguration` lives in
`spring-boot-kafka`, which is brought in by `spring-boot-starter-kafka` and **not** by
`spring-kafka`. The Maven repository showed it: `spring-boot-autoconfigure` contains no Kafka class
at all, `spring-kafka` depends on no Spring Boot artifact.

*Solution:* replace the dependency with `spring-boot-starter-kafka`. This single line was the whole
bug.

### 7.2 `ClassNotFoundException: com.fasterxml.jackson.databind.JavaType`

*Symptom:* after the fix above the consumer failed with that exception while creating the
deserializer.

*Cause:* Spring Boot 4 ships Jackson 3 (`tools.jackson`). `JsonSerializer` / `JsonDeserializer` from
Spring Kafka still import Jackson 2 classes, which are not on the runtime class-path.

*Solution:* use `JacksonJsonSerializer` / `JacksonJsonDeserializer`, the Jackson 3 variants that
Spring Kafka 4 provides. Services that do not have a web starter must also add
`spring-boot-starter-jackson`, because JSON support is a separate module in Boot 4.

### 7.3 Messages were produced but never consumed

*Symptom:* `order-events` contained the messages (`kafka-get-offsets` returned `order-events:0:2`),
the producer logged `Sent OrderPlaced`, the consumer logged `Subscribed to topic(s)` — and then
nothing. `kafka-consumer-groups --describe` timed out on `FIND_COORDINATOR` after 33 000 attempts.

*Cause:* with a single broker, `offsets.topic.replication.factor` defaults to 3, so the internal
`__consumer_offsets` topic can never be created. Without the offsets topic there is no group
coordinator and therefore no partition assignment.

*Solution:* set `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1` (and the transaction-state settings) on
the broker. A consumer group needs a coordinator; a producer does not, which is exactly the
asymmetry we observed.

### 7.4 `No qualifying bean of type CacheManager`

*Symptom:* product-service failed at start-up after `@EnableCaching` was added.

*Cause:* `spring-boot-starter-data-redis` depends on `spring-boot-starter`,
`spring-boot-data-redis` and `spring-messaging` only. The cache abstraction is the separate
`spring-boot-cache` module in Boot 4.

*Solution:* add `spring-boot-starter-cache`. The Redis cache manager then appears automatically.

### 7.5 A service without a web server cannot register with Eureka

*Symptom:* notification-service exited with
`ClassNotFoundException: org.springframework.boot.web.server.context.WebServerInitializedEvent`.

*Cause:* `EurekaAutoServiceRegistration` implements a listener for `WebServerInitializedEvent`,
which moved into the `spring-boot-web-server` module in Boot 4. A service without a web context has
neither the class nor the event.

*Solution:* give the service `spring-boot-starter-web`. It has no published port, but it has the
application context Eureka expects.

### 7.6 Consumers and producers during a rolling restart

*Symptom:* the first order after restarting the stack stayed `PENDING` for a while.

*Cause:* with two product instances the consumer group rebalances twice at start-up; during a
rebalance no partition is assigned and no message is processed. The log showed
`partitions assigned: []` and later `Adding newly assigned partitions: [order-events-0, ...]`.

*Solution:* none is needed for correctness — the offsets are committed after processing, so nothing
is lost. It is a reminder that a Kafka consumer group is not available for consumption while it
rebalances, which matters when a timeout (here: the 10 second checkout poll) is part of the design.

---

## 8. Running and demonstrating the system

```
docker compose up --build          # first time
docker compose up -d               # afterwards
```

Wait until MySQL, Redis and Elasticsearch are `healthy` and `config-server` is `healthy`.
Then only `http://localhost:8080` is used.

A demo path that touches every step:

1. `GET /api/products` - the catalogue (MySQL, cached in Redis).
2. `GET /api/products/1` twice - the second call is served from the Redis cache.
3. `POST /api/orders` with `{"items":[{"productId":1,"quantity":1}]}` - the order is created as
   `PENDING`, the price comes from product-service through Feign.
4. `GET /api/orders/{id}` - after a moment the status is `CONFIRMED` and the stock is one lower.
5. `docker compose logs notification-service` - `EMAIL sent for order N: CONFIRMED`.
6. Set the stock to 0 and repeat - the order becomes `REJECTED` and the stock stays 0.
7. `POST /api/carts/1/items` then `POST /api/carts/1/checkout` - the cart becomes an order, and it
   is cleared only on `CONFIRMED`.
8. `GET /api/search?q=laptop&minPrice=1000&maxPrice=2000` - the Elasticsearch query.
9. `http://localhost:8761` (temporarily published) - all instances registered.

---

## 9. Conclusion

The five steps build on each other, and each one changed the shape of the system rather than only
adding a library: Docker gave every service its own database, Kafka made the order flow asynchronous,
Elasticsearch separated searching from storing, Redis introduced a second kind of state (short lived
and cached), and Spring Cloud removed every hard-coded address from the code.

The largest part of the work was not writing the features but understanding where Spring Boot 4
differs from the versions the tutorials describe: the modular auto-configuration, Jackson 3, and the
cache and web-server modules. Those findings are collected in section 7 because they are the part of
this project that transfers best to the next one.
