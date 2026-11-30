# Theory questions - answers for the presentation

The teacher's `Questions.pdf` says: "A short, clear answer is enough for each one, but make sure you
understand the concepts behind them." So each answer below is two to four sentences, followed by the
place in ShopStream where it can be seen.

---

## A. Distributed systems

**1. What is a distributed system?**
A system whose components run on different machines and communicate over a network, but together
behave like one application for the user. In ShopStream the client sees one address (the gateway on
port 8080) although eight services and four infrastructure containers are involved.

**2. Name one advantage and one difficulty of distributed systems.**
Advantage: scalability and fault isolation - a failing notification-service does not stop ordering,
and product-service can run twice. Difficulty: partial failure and consistency - the network can fail
while a request is in flight, so a call may have happened without the caller knowing; that is why
ShopStream uses Kafka events and idempotency instead of synchronous calls for the stock step.

---

## B. Docker

**3. What is the difference between an image and a container?**
An image is an immutable template (layers, filesystem, start command); a container is a running
instance of that image with its own writable layer. In ShopStream `shopstream-product-service:latest`
is the image, and `product-service` and `product-service-2` are two containers started from it.

**4. What is a Dockerfile for?**
It describes how to build an image: base image, files to copy, commands to run, the port, the start
command. Our Dockerfiles are multi-stage - a JDK+Maven stage builds the jar, and the final stage keeps
only a JRE and the jar, which makes the image smaller.

**5. What does `-p 8080:80` mean?**
Publish the container's port 80 on port 8080 of the host: `-p host:container`. In ShopStream
`"8080:8080"` exposes the gateway, and every other service has no `ports:` entry at all, so it is
reachable only inside the Docker network.

**6. What does Docker Compose do?**
It starts several containers described in one YAML file, on one network, in the right order, with
volumes and environment variables. `depends_on` with `condition: service_healthy` makes a service wait
for its MySQL, so one command - `docker compose up --build` - starts the whole system.

---

## C. Kafka

**7. What is Kafka used for?**
Asynchronous, durable messaging between services: a producer writes an event to a topic and does not
wait for the consumers; the consumers read at their own pace and can even be down. ShopStream uses it
for the order flow, so placing an order does not block on stock reservation.

**8. Define producer, consumer and topic.**
A producer writes records into a topic; a consumer subscribes to a topic and reads records; a topic is
a named, durable log divided into partitions. In ShopStream `order-service` is the producer of
`order-events`, and `product-service` and `notification-service` are its consumers.

**9. What is a partition, and what is a consumer group?**
A partition is an ordered, append-only log; a topic is split into partitions so it can scale and be
read in parallel. A consumer group is a set of consumers that share those partitions - each partition
is read by exactly one member of the group. Our three topics have 3 partitions each, and
`product-service` and `notification-service` are two separate groups, so both see every event.

**10. What happens if two consumers from different groups listen to the same topic?**
Both receive every message, because each group has its own offsets. That is exactly the design here:
`product-service` reserves stock and `notification-service` sends the e-mail, from the same
`order-events` topic.

**11. Does Kafka delete a message after it is read?**
No. Reading does not remove anything: records stay until the retention time (or size) of the topic
expires - the default is 7 days. What a consumer group stores is its position (the offset) in the
partition, not a deletion.

---

## D. Elasticsearch

**12. What is Elasticsearch good at?**
Full-text search: it analyses text into terms, builds an inverted index and scores documents by
relevance, and it can combine text with structured filters (category, price range) and paging. That is
why `GET /api/search` in ShopStream asks Elasticsearch instead of MySQL.

**13. What is an index, and what format are documents stored in?**
An index is a collection of documents with a mapping (the schema of the fields), comparable to a table
in SQL. Documents are stored as JSON; ShopStream has the index `products` and every product is one JSON
document.

**14. What is the difference between `text` and `keyword` in Elasticsearch?**
`text` is analysed - lower-cased and split into terms - so it is searched, not filtered exactly.
`keyword` is stored as one exact value, so it is used for filters, sorting and aggregations. In
ShopStream `name` and `description` are `text`, `category` is `keyword`.

**15. What is the difference between a `match` and a `term` query?**
`match` analyses the query string with the field's analyser, so "laptop" also matches "Laptops" and
scores by relevance. `term` looks up the exact stored value and does not analyse, so it is the right
query for a `keyword` field such as `category`.

**16. What is a shard, and what is a replica?**
A shard is a horizontal piece of an index - it is what makes an index scalable, because shards can be
distributed over nodes. A replica is a copy of a shard on another node: it increases read throughput
and keeps the data available if a node fails.

---

## E. Redis

**17. What is Redis, and why is it so fast?**
An in-memory key-value store with rich data types, used here as a cache and as the shopping cart
store. It is fast because everything is kept in RAM, there is no SQL parsing or disk access per
operation, and the single-threaded event loop avoids locking.

**18. Name three Redis data types.**
String, hash, list, set and sorted set. ShopStream uses a hash for the cart (`@RedisHash("carts")`
stores the fields of one cart under one key) and strings for the cached product.

**19. What does `EXPIRE` / `TTL` do?**
`EXPIRE key seconds` sets a lifetime; Redis removes the key when it reaches zero, and `TTL key` returns
the remaining seconds. ShopStream sets 86400 seconds (24 hours) on a cart through `@TimeToLive`, so an
abandoned cart deletes itself.

**20. Does `MULTI`/`EXEC` roll back on errors?**
No, not like a SQL transaction. Errors that are detected when the commands are queued (syntax errors)
abort the whole transaction at `EXEC`; errors raised while executing a queued command do not undo the
commands that already ran. This is why optimistic locking with `WATCH` exists.

**21. If Redis keeps data in memory, can it survive a restart?**
Only if persistence is enabled: RDB takes snapshots and AOF appends every write; with neither, a
restart loses the data. In ShopStream the cart is allowed to be lost (it has a TTL anyway), so the
`redis-data` volume with the default configuration is enough; the durable data lives in MySQL.

---

## F. Spring Cloud

**22. What problem does service discovery solve?**
It removes the fixed addresses from the code: instead of hard-coded host and port, a service asks the
registry for the instances of a name. With containers the addresses change on every start, so a
registry is the only practical way - in ShopStream nothing but service names appears in the code.

**23. What is Eureka?**
The registry in Spring Cloud Netflix: a server where every service registers itself, and a client that
caches the list of instances and refreshes it. Our `discovery-server` runs on port 8761 and every
service registers with it.

**24. What does a service send to Eureka when it starts?**
A registration with its `spring.application.name`, host, port, health-check URL and metadata, with the
status `UP`. After that it renews the registration every 30 seconds.

**25. How does Eureka know an instance is still alive?**
By the lease renewal (heartbeat) every 30 seconds. If the renewals stop, the instance is evicted after
around 90 seconds; with self-preservation enabled Eureka stops evicting when too many renewals are
missing, to survive a network partition.

**26. What is `spring.application.name` used for?**
It is the name the service registers under and the name other services use to call it - it becomes the
`lb://product-service` in the gateway and the `@FeignClient(name = "product-service")`. It is also the
name the config server uses to pick `product-service.yml`.

**27. Where does the config server usually read settings from?**
From a Git repository (the default), so configuration is versioned; it can also read from a local
folder with the `native` profile, from Vault or from a database. ShopStream uses the `native` profile
with the folder `config-repo/` inside the repository.

**28. Two files set the same property: `application.properties` and `student-service.properties`. Which wins?**
The service-specific one (`student-service.properties`) wins, because `application.properties` is the
default for every application and the file named after the application is more specific. Profile
specific files (`application-docker.properties`) override the default one in the same way.

**29. What is load balancing?**
Distributing requests over several instances of the same service so that no instance is overloaded and
the system survives one instance failing. ShopStream runs two `product-service` instances and both
Feign and the gateway alternate between them.

**30. Client-side vs server-side load balancing?**
Client side: the caller asks the registry for the instance list and chooses one itself - that is Feign
with Spring Cloud LoadBalancer in order-service. Server side: the caller sends the request to one
address and that component (the gateway) chooses the instance - that is `lb://` in `api-gateway`.

**31. What is the default load-balancing algorithm in Spring?**
Round robin (`RoundRobinLoadBalancer`). Other choices are random or a weighted/custom implementation
of `ReactorServiceInstanceLoadBalancer`.

**32. What are the parts of a gateway route?**
An `id`, a target `uri` (here `lb://product-service`), one or more `predicates` that decide when the
route matches (for example `Path=/api/products/**`) and optional `filters` that modify the request or
response (here `StripPrefix=1`).

**33. Predicates vs filters?**
A predicate answers "does this request belong to this route?"; a filter changes the request before it
is forwarded or the response before it is returned. Predicates decide, filters modify.

**34. Name one task besides routing that a gateway can do.**
Adding or validating headers - ShopStream's `RequestIdFilter` sets `X-Request-Id`, forwards it
downstream, copies it into the response and logs the request. Authentication, rate limiting and
circuit breaking are the other usual tasks.

---

## Part 2 - live tasks during the presentation

The e-mail says: "I will ask you to perform some tasks live in your application, for example adding a
new product, placing an order. After showing that a feature works, you will need to explain how you
developed it. Please be ready to show and explain the related parts of your code."

| Live task | What to do | Which files to open |
|---|---|---|
| Add a new product | `POST /api/products` with name, description, category, price, stock | `product-service/.../ProductController.java` (the `@PostMapping`), then `ProductEventPublisher` (the `ProductCreated` event), then `search-service/.../ProductEventConsumer` (the document is indexed) |
| Place an order | `POST /api/orders` with `{"items":[{"productId":1,"quantity":2}]}` | `order-service/.../OrderController` (`PENDING`, Feign price call, `KafkaTemplate.send`), `product-service/.../ProductKafkaConsumer` + `StockReservationService` (the transaction and the idempotency table), `order-service/.../StockEventConsumer` (status to CONFIRMED) |
| Show the cart | `POST /api/carts/1/items`, then `GET /api/carts/1` | `cart-service/.../Cart.java` (`@RedisHash`, `@TimeToLive`), `CartController`, `CheckoutService` (polling before clearing) |
| Search | `GET /api/search?q=laptop` | `search-service/.../ProductDocument` (`@Document`, `@Field` types) and `SearchController` (`NativeQuery`, multi-match, term filter, range filter) |
| Show the gateway | `GET /api/products/1` and look at the response header | `api-gateway/.../RequestIdFilter.java`, `api-gateway/src/main/resources/application.yml` (the `lb://` routes) |

**Before the presentation**

1. `docker compose up -d` and wait until `docker compose ps` shows every service `Up`.
2. Reset the demo data: `stock = 10` for product 1, so the reject path can be shown later.
3. Have these windows open: a terminal in `C:\ShopStream`, Postman (or PowerShell) with the four
   requests ready, VS Code with the file list above.
4. Keep `docs/REPORT.pdf` open on the architecture page.
