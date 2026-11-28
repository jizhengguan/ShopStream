# ShopStream - Demo and Q&A notes

Presentation: Wednesday 9 December, 15 minutes + questions.

The first part is the demo path (report section 8). The second part is a list of the questions
that are likely to come up, split into "course material" and "your project". The answers are short
on purpose: one or two sentences plus the concrete number or class name from ShopStream.

---

## Part 1 - Demo path (about 12 minutes)

| # | Action | What to say |
|---|---|---|
| 1 | `docker compose ps` | "One command starts eight services and four infrastructure containers. Only the gateway port 8080 is published." |
| 2 | `GET /api/products` | "The catalogue comes from product-service, MySQL per service." |
| 3 | `GET /api/products/1` twice, then product-service log | "First call reads MySQL, second is served from Redis. The log shows a single `CACHE MISS`." |
| 4 | `POST /api/orders` | "The order is stored as PENDING. The price is not sent by the client, it is read from product-service through Feign." |
| 5 | `GET /api/orders/{id}` after 10 s | "product-service reserved the stock in one transaction and published `StockReserved`; order-service consumed it and set CONFIRMED." |
| 6 | notification-service log | "Exactly one e-mail per final status, even though two topics carry the same information." |
| 7 | set stock 0, `POST /api/orders` again | "Now the order is REJECTED and the stock stays 0 - the transaction deducts nothing." |
| 8 | cart add item, `POST /carts/1/checkout` | "The cart becomes an order and is cleared only when the order was CONFIRMED. The cart has a 24 h TTL in Redis." |
| 9 | `GET /api/search?q=laptop&minPrice=1000&maxPrice=2000` | "Text match on name and description, plus a keyword filter and a price range, with paging." |
| 10 | gateway response headers | "The gateway generated `X-Request-Id` and logged it, so one request can be followed across services." |
| 11 | Eureka dashboard (optional) | "PRODUCT-SERVICE has two instances; Feign and the gateway alternate between them." |

---

## Part 2 - Likely questions

### A. Kafka

**A1. What is a topic, a partition and an offset?**
A topic is a logical stream; it is split into partitions, each an append-only log. An offset is the
position of a record inside its partition. In ShopStream `order-events` has 3 partitions.

**A2. Why do you use `orderId` as the message key?**
Kafka hashes the key to choose the partition, so all events of one order go to the same partition and
keep their order. Without a key the records would be spread over the partitions and the order would
not be guaranteed.

**A3. What is a consumer group?**
A group is a set of consumers that share the partitions of the subscribed topics: each partition is
read by exactly one member. `product-service` is one group, `notification-service` another, so both
receive every event independently.

**A4. What happens to the offset when a consumer restarts?**
The committed offset is stored in the internal `__consumer_offsets` topic, so a consumer continues
where it stopped. With `auto-offset-reset: earliest` a brand-new group starts from the beginning.

**A5. How did you make the stock reservation idempotent?**
The `processed_orders` table stores the `orderId` of every order that was already reserved. A second
`OrderPlaced` with the same id finds the row and returns without touching the stock.

**A6. How do you guarantee that a multi-line order is either fully reserved or fully rejected?**
`StockReservationService.reserve` is one `@Transactional` method: it first checks every line, then
deducts all of them, then writes `processed_orders`. A missing product or a short stock returns
`REJECTED` before anything is saved, so the transaction writes nothing.

**A7. Why is the reply published after the transaction?**
The consumer method calls the transactional service and publishes `StockReserved` only after it
returns, that is after the commit. Publishing inside the transaction would let a consumer see an
event for data that is not visible yet.

**A8. Why KRaft instead of ZooKeeper?**
Kafka 4.0 removed ZooKeeper; the broker keeps its metadata with Raft and a controller node. One
container is enough for development.

**A9. What did you have to change to make a single broker work?**
`KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1` (and the transaction-state settings). The default of 3
makes the internal offsets topic impossible to create, so the group coordinator never appears and
consumers get no partition.

### B. Elasticsearch

**B1. What is the difference between `text` and `keyword`?**
`text` is analysed (lower-cased, split into terms) and used for searching; `keyword` is stored as one
exact value and used for filtering and aggregations. In ShopStream `name` and `description` are
`text`, `category` is `keyword`.

**B2. Why did you define the mapping explicitly?**
Dynamic mapping guesses types and would make `description` a `text` with the standard analyser only
by luck, and `category` a `text` as well, which breaks exact filtering. `@Document` and `@Field`
make the mapping part of the code and reproducible.

**B3. Difference between `must` and `filter` in a bool query?**
`must` contributes to the score, `filter` does not. The category and the price range are filters
because they are yes/no conditions; the text query is a `must` because relevance matters.

**B4. How does the index stay in sync?**
product-service publishes `ProductCreated`, `ProductUpdated` and `ProductDeleted`; search-service
consumes them and saves or deletes the document. No polling and no direct database access.

### C. Redis

**C1. Why is the cart in Redis and not in MySQL?**
A cart is short-lived, written often and read by key only. Redis gives key access, an automatic
expiry and no schema. Order history needs durability, so it stays in MySQL.

**C2. How does the TTL work?**
`@TimeToLive` on the `ttl` field of the `@RedisHash` entity sets the key expiry; ShopStream writes
86400 seconds on every change, so an abandoned cart disappears after 24 hours.

**C3. How do you avoid stale cache entries?**
Two mechanisms: `@CacheEvict` on update, delete and stock reservation, plus a 60 s cache TTL as a
safety net. The cache is read-through via `@Cacheable` on a separate bean, because a self-invocation
inside the same class would bypass the proxy.

### D. Spring Cloud

**D1. What does Eureka do?**
It is a registry: each service registers host and port at start-up and renews a heartbeat every 30 s.
Clients ask Eureka for the instance list instead of using a fixed address.

**D2. Client-side versus server-side load balancing in your project?**
Feign is client side: order-service asks LoadBalancer for a `product-service` instance and calls it
directly. The gateway is server side: it receives the client request and forwards it to an instance.

**D3. What does `lb://product-service` mean?**
It is a URI without a host: the gateway asks the load balancer to resolve the service name to a live
instance, instead of forwarding to a fixed address.

**D4. What does `StripPrefix=1` do?**
It removes the first path segment, so `/api/products/1` reaches product-service as `/products/1`.
Without it the service would look for `/api/products/1` and answer 404.

**D5. Why must the gateway not have `spring-boot-starter-web`?**
Spring Cloud Gateway runs on Netty (WebFlux). Adding the servlet starter makes Spring Boot start a
Tomcat and the application then fails or serves nothing, so the gateway only has
`spring-boot-starter-gateway-server-webflux`.

**D6. What is in config-server and why?**
The folder `config-repo/`: a shared `application.yml` (Eureka URL, Kafka bootstrap, topic names) and
one file per service (datasource, Redis, Kafka consumer). Changing a topic name or a database URL is
a configuration change, not a rebuild.

### E. Docker

**E1. Why one MySQL container per service?**
Database per service: the services do not share tables, and one service cannot read another's data.
That is what makes them independently deployable.

**E2. Why a multi-stage build?**
The builder stage has the JDK and Maven and produces the jar; the final image has only a JRE and the
jar, which keeps it small and removes the build tools from production.

**E3. How does a container find another container?**
By the compose service name: Docker's internal DNS resolves `mysql-product`, `kafka`,
`discovery-server`. That is why nothing points to `localhost` - inside a container that is the
container itself.

### F. About this project

**F1. What was the hardest part?**
Spring Boot 4 is much more modular than the versions most tutorials describe: the Kafka
auto-configuration lives in its own module, Jackson is version 3, the cache abstraction is a separate
starter and `WebServerInitializedEvent` moved out of the core. Each of those appears as a startup
failure that does not mention the real cause - for example `No qualifying bean of type KafkaTemplate`
when the actual problem is a missing starter.

**F2. What would you change with more time?**
Three things: publish a `ProductUpdated` event when stock is reserved so the search index shows the
current stock; replace the checkout polling with a `StockReserved`-driven callback; and add an
integration test that starts the compose stack and checks the happy path.

**F3. Where is the single point of failure?**
Kafka, Redis and Elasticsearch each run as one container without replicas, and the gateway is a
single instance. For the course a single node is enough; in production each would need replicas and
the gateway would run behind another load balancer.
