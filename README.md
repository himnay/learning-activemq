# <span style="color:hsl(320,80%,58%)">learning-activemq</span>

Spring Boot + ActiveMQ Classic learning project — event-driven style. A REST API publishes a typed `OrderCreatedEvent` as JSON (Jackson message converter with type-id mappings, shared records in a common module); a standalone consumer subscribes with [`@JmsListener`][JmsListener]s. Around that one event the project demonstrates the classic messaging patterns: plain pub/sub, virtual-topic round-robin, request-reply, durable subscriptions, and redelivery with per-queue DLQs.

<a id="table-of-contents"></a>
## <span style="color:hsl(98,80%,58%)"><a name="h-00-table-of-contents"><img src="images/icons/heading/README/00-table-of-contents.svg" height="36" align="middle" alt="Table of Contents"></a></span>

**Part 1 — The Project**

1. 🏗️ [Architecture](#architecture) · 🧩 [Types](#types)
2. 📦 [Modules](#modules)
3. ✉️ [Events & serialization](#events--serialization)
4. 🚀 [Quick start](#quick-start)
5. 🌐 [API](#api)
6. 🧠 [Topics vs Queues](#topics-vs-queues-in-activemq)
7. 🔁 [Pattern: round-robin over a virtual topic](#round-robin-demo-virtual-topic)
8. 🤝 [Pattern: request-reply](#request-reply-jmsreplyto--jmscorrelationid)
9. 📌 [Pattern: durable topic subscription](#durable-topic-subscription)
10. 💾 [Message persistence](#message-persistence)
11. ☠️ [Pattern: redelivery + per-queue DLQ](#redelivery--per-queue-dlq)
12. 🖥️ [The broker: console & config](#activemq-broker)
13. ⚙️ [Configuration](#configuration)
14. 🤝 [Insomnia](#insomnia) · 📊 [Observability](#observability)

**Part 2 — [ActiveMQ Deep Dive](#activemq-deep-dive)**

1. 💡 [What is ActiveMQ](#1-what-is-activemq)
2. 🏗️ [Broker architecture](#2-broker-architecture)
3. 📦 [Destinations: queues](#3-destinations-queues)
4. 📣 [Destinations: topics](#4-destinations-topics)
5. ✉️ [Anatomy of a message](#5-anatomy-of-a-message)
6. ⚡ [Message consumption: prefetch and dispatch](#6-message-consumption-prefetch-and-dispatch)
7. ✅ [Acknowledgement modes and transactions](#7-acknowledgement-modes-and-transactions)
8. 🔁 [Competing consumers and round-robin](#8-competing-consumers-and-round-robin)
9. 📌 [Durable subscriptions](#9-durable-subscriptions)
10. 🪄 [Virtual topics](#10-virtual-topics)
11. 💾 [Persistence: KahaDB](#11-persistence-kahadb)
12. ☠️ [Redelivery and dead-letter queues](#12-redelivery-and-dead-letter-queues)
13. 🎯 [Selectors, exclusive consumers, message groups](#13-selectors-exclusive-consumers-message-groups)
14. ⏰ [Scheduled and delayed delivery](#14-scheduled-and-delayed-delivery)
15. 🚦 [Memory limits and flow control](#15-memory-limits-and-flow-control)
16. 🛡️ [High availability and networks of brokers](#16-high-availability-and-networks-of-brokers)
17. 🌱 [Spring Boot integration model](#17-spring-boot-integration-model)
18. 📊 [Monitoring: console, JMX, advisory topics](#18-monitoring-console-jmx-advisory-topics)
19. ⚖️ [ActiveMQ vs Kafka vs RabbitMQ](#19-activemq-vs-kafka-vs-rabbitmq)
20. 🗺️ [How this project maps to all of the above](#20-how-this-project-maps-to-all-of-the-above)

---

<a id="architecture"></a>
## <span style="color:hsl(235,80%,58%)">1. 🏗️ <a name="h-01-architecture"><img src="images/icons/heading/README/01-architecture.svg" height="36" align="middle" alt="Architecture"></a></span>

```mermaid
flowchart LR
    client[REST Client / Insomnia] -->|"POST /v1/events/orders/bulk"| pub[activemq-publisher :8080]
    client -->|"POST /v1/orders/quote"| pub
    pub -->|"order-created (seq 1..N)"| vt[(VirtualTopic.orders)]
    pub <-->|request-reply| qq[[orders.quote.queue]]
    vt -->|"plain + durable topic subscribers"| con[activemq-consumer :8081]
    vt -->|"workerA / workerB queues (round-robin)"| con
    qq <--> con
```

<a id="types"></a>
## <span style="color:hsl(13,80%,58%)">🧩 <a name="h-00-types"><img src="images/icons/heading/README/00-types.svg" height="36" align="middle" alt="Types"></a></span>

![messaging-broker-types.png](images/messaging-broker-types.png)

<a id="modules"></a>
## <span style="color:hsl(150,80%,58%)">2. 📦 <a name="h-02-modules"><img src="images/icons/heading/README/02-modules.svg" height="36" align="middle" alt="Modules"></a></span>

| Module               | Port | What it does                                                                                    |
|----------------------|------|-------------------------------------------------------------------------------------------------|
| `activemq-common`    | —    | Shared library: the event records + `JmsEventConverterConfig` (JSON converter)                  |
| `activemq-publisher` | 8080 | REST API (`POST /v1/events/*`) → builds an event, publishes it to its topic, stamps `messageId` |
| `activemq-consumer`  | 8081 | [`@JmsListener`][JmsListener]s — topic listeners, virtual-topic workers, quote responder        |

All modules inherit from the root POM (shared: `spring-boot-starter-activemq`, actuator, Lombok, test) which inherits from `super-pom` (Spring Boot 4.1 parent, Java 27, BOM).

<a id="events--serialization"></a>
## <span style="color:hsl(288,80%,58%)">3. ✉️ <a name="h-03-events-serialization"><img src="images/icons/heading/README/03-events-serialization.svg" height="36" align="middle" alt="Events &amp; serialization"></a></span>

| Event                     | Destination                            | Fields                                                                          |
|---------------------------|----------------------------------------|---------------------------------------------------------------------------------|
| `OrderCreatedEvent`       | `VirtualTopic.orders`                  | orderId, product, quantity, amount, createdAt                                   |
| `OrderQuoteRequest/Reply` | `orders.quote.queue`                   | request-reply pair (see [pattern](#request-reply-jmsreplyto--jmscorrelationid)) |

Serialization: [`JacksonJsonMessageConverter`][JacksonJsonMessageConverter] writes JSON text messages and sets an `_event` type-id header (`order-created`, `order-quote-request`, `order-quote-reply`). The consumer maps that header back to its event class — both sides share the records via `activemq-common`, and the type-id (not the class name) travels on the wire.

Contracts are OpenAPI 3.1, one spec per module:

- [`activemq-common/.../openapi/activemq-events.yaml`](activemq-common/src/main/resources/openapi/activemq-events.yaml) — the three event schemas + webhook entries modelling broker→subscriber delivery.
- [`activemq-publisher/.../openapi/activemq-publisher-api.yaml`](activemq-publisher/src/main/resources/openapi/activemq-publisher-api.yaml) — the REST endpoints. The `OrderRequest`/`BulkPublishResponse` DTOs are **generated from this spec** at build time (openapi-generator, contract-first) — there are no hand-written DTO classes in the publisher; validation rules come from the schema constraints.

Topics are pub/sub (`spring.jms.pub-sub-domain: true` on both sides): every live subscriber gets a copy, and listener concurrency stays at 1 — extra topic consumers would each receive a duplicate.

Every listener also logs the JMS destination it consumed from (`from=topic://VirtualTopic.orders`, `from=queue://Consumer.workers.VirtualTopic.orders`) via the `jms_destination` header.

### <span style="color:hsl(65,80%,50%)">Message properties — the JMS version of Kafka producer headers</span>

`EventHeaderPostProcessor` (a [`MessagePostProcessor`][MessagePostProcessor]) runs after the converter builds the message and stamps metadata as **JMS properties**, keeping it out of the JSON body:

```java
jmsTemplate.convertAndSend(topic, event, new EventHeaderPostProcessor("order-created", messageId));
```

| Property             | Example              | Kafka analogue                  |
|----------------------|----------------------|---------------------------------|
| `messageId`          | uuid                 | header                          |
| `eventType`          | `order-created`      | header                          |
| `source`             | `activemq-publisher` | header                          |
| `publishedAtEpochMs` | `1784352579427`      | record timestamp                |
| `seq` (bulk only)    | `42`                 | header                          |
| `_event`             | set by converter     | — (type id for deserialization) |

Unlike Kafka headers, JMS properties are broker-visible: usable in consumer selectors (`selector = "eventType = 'order-created'"`) and shown when browsing queues in the web console. Consumers read them with [`@Header("seq")`][Header] etc.

<a id="quick-start"></a>
## <span style="color:hsl(203,80%,58%)">4. 🚀 <a name="h-04-quick-start"><img src="images/icons/heading/README/04-quick-start.svg" height="36" align="middle" alt="Quick start"></a></span>

Prerequisites: Java 27, Maven, Docker (for the ActiveMQ broker).

```bash
# 1. Start ActiveMQ
docker compose up -d
# web console: http://localhost:8161/admin/ — admin/admin

# 2. Build everything
mvn clean install

# 3. Start consumer (terminal 1)
mvn -pl activemq-consumer spring-boot:run

# 4. Start publisher (terminal 2)
mvn -pl activemq-publisher spring-boot:run

# 5. Publish events (count=1 for a single event)
curl -X POST 'http://localhost:8080/v1/events/orders/bulk?count=1' \
  -H "Content-Type: application/json" \
  -d '{"product": "Laptop", "quantity": 2, "amount": 2499.98}'
```

One published event reaches both topic subscribers, and exactly ONE of the competing workers — consumer log:

```
Consumed order-created from=topic://VirtualTopic.orders id=<uuid> orderId=<uuid> product=Laptop qty=2 amount=2499.98
DURABLE consumed order-created from=topic://VirtualTopic.orders id=<uuid> orderId=<uuid> product=Laptop qty=2
workerA consumed from=queue://Consumer.workers.VirtualTopic.orders seq=1 orderId=<uuid> thread=...
```

<a id="api"></a>
## <span style="color:hsl(340,80%,58%)">5. 🌐 <a name="h-05-api"><img src="images/icons/heading/README/05-api.svg" height="36" align="middle" alt="API"></a></span>

The publish endpoint returns `202 Accepted`:

```json
{
  "count": 100,
  "topic": "VirtualTopic.orders",
  "publishedAt": "2026-07-17T19:00:00Z"
}
```

| Endpoint                              | Request body                                | Notes                                                        |
|---------------------------------------|---------------------------------------------|--------------------------------------------------------------|
| `POST /v1/events/orders/bulk?count=N` | `{"product", "quantity", "amount"}`         | N seq-numbered events to the virtual topic (1–1000, default 100); product not blank, numbers positive |
| `POST /v1/orders/quote`               | same body                                   | request-reply — returns `200 {approved, totalPrice, note}`   |

Invalid payloads get `400`. The server generates `orderId` and the timestamp.

<a id="topics-vs-queues-in-activemq"></a>
## <span style="color:hsl(118,80%,58%)">6. 🧠 <a name="h-06-topics-vs-queues-in-activemq"><img src="images/icons/heading/README/06-topics-vs-queues-in-activemq.svg" height="36" align="middle" alt="Topics vs Queues in ActiveMQ"></a></span>

The mental model behind every pattern below:

| Aspect                 | Queue (point-to-point)                           | Topic (pub/sub)                                      |
|------------------------|--------------------------------------------------|------------------------------------------------------|
| Delivery               | Each message goes to exactly **one** consumer    | Each message goes to **every** active subscriber     |
| Multiple consumers     | Compete — broker round-robins between them       | Duplicate — each one gets its own copy               |
| Offline consumer       | Messages wait in the queue (retained)            | Message lost unless subscriber is durable            |
| Browsing (console/GUI) | Yes — pending messages + bodies visible          | No — only enqueue/dequeue counters                   |
| Typical use            | Work distribution, task processing               | Event broadcast, notifications                       |
| Spring switch          | `spring.jms.pub-sub-domain: false` (default)     | `spring.jms.pub-sub-domain: true`                    |

**Virtual topics** combine both: publish once to a topic, consume from queues. The broker watches the naming convention — any queue named `Consumer.<group>.VirtualTopic.<name>` automatically receives a **copy** of every message published to topic `VirtualTopic.<name>`. No broker config needed, just the names.

- Each *group queue* gets all messages (topic-style fan-out across groups).
- Within one group queue, competing consumers split them round-robin (queue-style work sharing).
- Same mental model as Kafka consumer groups: group = "gets all the data", consumers in the group = "share the work".

What this project runs:

| Kind           | Destination                                             | Consumers                                       |
|----------------|---------------------------------------------------------|-------------------------------------------------|
| Virtual topic  | `VirtualTopic.orders` (publish side only)               | — (broker copies into queues below)             |
| Queue          | `Consumer.workers.VirtualTopic.orders`                  | workerA + workerB, 3 consumers each — all 6 compete (round-robin) |
| Queue          | `orders.quote.queue`                                    | 1 quote responder (request-reply)               |

So one bulk message is copied **once** into the shared worker queue, and exactly one of the 6 consumers receives it. 100 published → ~50 workerA + ~50 workerB. (Separate `Consumer.workerA.*` / `Consumer.workerB.*` queues would instead give each group its own copy — see §10.)

<a id="round-robin-demo-virtual-topic"></a>
## <span style="color:hsl(255,80%,58%)">7. 🔁 <a name="h-07-round-robin-demo-virtual-topic"><img src="images/icons/heading/README/07-round-robin-demo-virtual-topic.svg" height="36" align="middle" alt="Round-robin demo (virtual topic)"></a></span>

`POST /v1/events/orders/bulk?count=100` publishes a numbered burst of `OrderCreatedEvent`s to the **virtual topic** `VirtualTopic.orders`. The broker copies each message into the shared work queue, where the workerA and workerB listeners (3 competing consumers each) **compete** — the broker hands every message to exactly ONE of them, round-robin:

```
publisher ──▶ VirtualTopic.orders ──▶ Consumer.workers.VirtualTopic.orders ──▶ workerA | workerB (one wins per message, ~50/50)
```

- **Load balancing**: the broker deals the queue's messages round-robin over all six consumers, and each listener's three consumers subscribed one after the other, so seqs arrive in runs of three per worker. Verified run, 20 published: `1–3 → workerB, 4–6 → workerA, 7–9 → workerB…`, 9 for workerA and 11 for workerB. Round-robin only happens between consumers of the *same* queue.
- **Want group fan-out instead** (each worker gets every message, Kafka consumer-group style)? Give each listener its own queue name in `app.queues.*` — e.g. `Consumer.workerA.VirtualTopic.orders` and `Consumer.workerB.VirtualTopic.orders`; the broker then copies each message into both.
- Virtual-topic queues are real queues — browsable in the web console under **Queues**, unlike plain topics.

```bash
curl -X POST 'http://localhost:8080/v1/events/orders/bulk?count=100' \
  -H "Content-Type: application/json" \
  -d '{"product": "Widget", "quantity": 1, "amount": 9.99}'
```

<a id="request-reply-jmsreplyto--jmscorrelationid"></a>
## <span style="color:hsl(33,80%,58%)">8. 🤝 <a name="h-08-request-reply-jmsreplyto-jmscorrelationid"><img src="images/icons/heading/README/08-request-reply-jmsreplyto-jmscorrelationid.svg" height="36" align="middle" alt="Request-reply (JMSReplyTo + JMSCorrelationID)"></a></span>

Synchronous question over asynchronous messaging: `POST /v1/orders/quote` asks the consumer to price an order and waits for the answer.

```mermaid
sequenceDiagram
    participant C as REST client
    participant P as Publisher (QuoteService)
    participant Q as orders.quote.queue
    participant R as Consumer (QuoteRequestListener)
    participant T as temp reply queue
    C->>P: POST /v1/orders/quote
    P->>Q: OrderQuoteRequest (JMSReplyTo=temp, JMSCorrelationID=uuid)
    Q->>R: dispatch
    R->>T: OrderQuoteReply (JMSCorrelationID copied)
    T->>P: reply received
    P->>C: 200 {approved, totalPrice, note}
```

How the pieces work:

- **Publisher** — `queueJmsTemplate.sendAndReceive(...)` creates a **temporary reply queue**, stamps it as `JMSReplyTo` plus a `JMSCorrelationID`, sends, and blocks (5s timeout → `504`). Queue semantics required, so a second, non-primary [`JmsTemplate`][JmsTemplate] bean exists just for this (`QueueJmsConfig`).
- **Consumer** — `QuoteRequestListener` simply **returns** `OrderQuoteReply` from the [`@JmsListener`][JmsListener] method; Spring sends it to the request's `JMSReplyTo` and copies the correlation ID. No manual reply plumbing.
- **Expiry** — the request is sent with a time-to-live equal to the 5s wait (`QueueJmsConfig.REQUEST_TIMEOUT_MS`). A request nobody answered in time expires on the queue (the broker dead-letters it to `DLQ.orders.quote.queue`). Without the TTL it waits for the next responder, whose reply then goes to a temporary queue the publisher has already deleted. Verified: consumer down → `504`; consumer restarted → the stale request is never handled.
- Business rule for the demo: `total = unitPrice × quantity`, approved while ≤ 5000.

```bash
curl -X POST http://localhost:8080/v1/orders/quote \
  -H "Content-Type: application/json" \
  -d '{"product": "Laptop", "quantity": 2, "amount": 1200.00}'
# → {"approved":true,"totalPrice":2400.00,"note":"within approval limit"}
```

<a id="durable-topic-subscription"></a>
## <span style="color:hsl(170,80%,58%)">9. 📌 <a name="h-09-durable-topic-subscription"><img src="images/icons/heading/README/09-durable-topic-subscription.svg" height="36" align="middle" alt="Durable topic subscription"></a></span>

Plain topic subscribers miss whatever is published while they're offline. `DurableOrderListener` registers a **durable subscription** on the `VirtualTopic.orders` topic (identity = `clientId` `activemq-consumer` + subscription `orders-durable-sub`) — the broker stores missed events and replays them on reconnect.

```mermaid
sequenceDiagram
    participant P as Publisher
    participant B as Broker
    participant D as Durable subscriber
    D->>B: subscribe (clientId + subscription name)
    D--xB: consumer stopped
    P->>B: orders published while offline (x3)
    Note over B: stored for the durable subscription
    D->>B: consumer restarts
    B-->>D: replays all 3 (plain subscriber gets nothing)
```

Implementation note: a `clientId` must be set before the connection starts, which Boot's shared [`CachingConnectionFactory`][CachingConnectionFactory] forbids — so `durableTopicListenerFactory` builds its own private connection factory (deliberately not a Spring bean; a second [`ConnectionFactory`][ConnectionFactory] bean would switch off Boot's auto-configuration). Because Boot doesn't manage that factory, the method applies Boot's connection details and the `RedeliveryConfig` customizer to it itself. The listener container then sets the `clientId` on the one connection it opens, and closes it on shutdown.

Try it: stop the consumer → `POST /v1/events/orders/bulk?count=3` → start the consumer → watch 3 `DURABLE consumed ...` catch-up lines; the plain listener stays silent (verified on ActiveMQ 6.3.2).

<a id="message-persistence"></a>
## <span style="color:hsl(308,80%,58%)">10. 💾 <a name="h-10-message-persistence"><img src="images/icons/heading/README/10-message-persistence.svg" height="36" align="middle" alt="Message persistence"></a></span>

Queued messages survive a broker restart — two halves make that true:

- **Producer side** — both [`JmsTemplate`][JmsTemplate]s send with [`DeliveryMode.PERSISTENT`][DeliveryMode] (`setExplicitQosEnabled(true)` + `setDeliveryPersistent(true)` in `QueueJmsConfig`): the broker writes each message to its KahaDB journal *before* acknowledging the send.
- **Broker side** — docker-compose mounts the `activemq-data` volume over `/opt/apache-activemq/data`, which holds KahaDB. `docker restart` (or a crash) keeps the journal.

```mermaid
flowchart LR
    p[publisher] -->|"PERSISTENT send"| b((broker))
    b -->|"write before ack"| k[("KahaDB<br/>activemq-data volume")]
    b -. "restart / crash" .-> b2((broker back up))
    k -->|"journal replayed"| b2
    b2 --> c[consumer drains backlog]
```

Verified live: consumer stopped → 5 events published (5 pending in each worker queue) → `docker restart activemq` → queues still hold 5+5 → consumer started → all delivered, including the durable subscription's 5 stored copies. Note the scope: **queues and durable subscriptions** persist; plain topic subscribers still only get what's published while they're connected.

<a id="redelivery--per-queue-dlq"></a>
## <span style="color:hsl(85,80%,58%)">11. ☠️ <a name="h-11-redelivery-per-queue-dlq"><img src="images/icons/heading/README/11-redelivery-per-queue-dlq.svg" height="36" align="middle" alt="Redelivery + per-queue DLQ"></a></span>

What happens when a listener throws — demonstrated end-to-end:

```mermaid
flowchart LR
    q[["Consumer.workers.<br/>VirtualTopic.orders"]] --> l[workerA / workerB listener]
    l -->|"seq % fail-seq-multiple == 0<br/>throws"| rb["rollback (transacted session)"]
    rb -->|"redeliver after 0.5s, 1s, 2s"| q
    rb -->|"4th failure"| dlq[["DLQ.Consumer.workers.<br/>VirtualTopic.orders"]]
```

- **Client-side redelivery policy** (`RedeliveryConfig`): 3 redeliveries, initial delay 500ms, exponential backoff ×2 → attempts at ~0s, 0.5s, 1s, 2s. Boot's listener sessions are transacted, so an exception rolls the message back.
- **Broker-side per-queue DLQ** (`broker/activemq.xml`, mounted by docker-compose): `individualDeadLetterStrategy` with prefix `DLQ.` — poison messages land in `DLQ.<original-queue>` instead of the shared `ActiveMQ.DLQ`, so failures stay attributable. Browsable in the console under Queues.
- **Failing-listener demo**: set `app.listener.fail-seq-multiple` (default 0 = off) and whichever worker receives a divisible `seq` throws (both must — with a shared queue, round-robin sends every even seq to workerB):

```bash
# run consumer with the poison switch on
mvn -pl activemq-consumer spring-boot:run -Dspring-boot.run.arguments=--app.listener.fail-seq-multiple=10

# publish 10 — seq 10 fails 4 times (0.5s/1s/2s backoff), then dead-letters
curl -X POST 'http://localhost:8080/v1/events/orders/bulk?count=10' \
  -H "Content-Type: application/json" -d '{"product": "Widget", "quantity": 1, "amount": 9.99}'
```

Verified run (ActiveMQ 6.3.2, Sep 2026, `count=20` with the switch at 10): seq 10 and seq 20 each fail 4 times, at 0s, 0.5s, 1s and 2s, then `DLQ.Consumer.workers.VirtualTopic.orders` holds 2; the other 18 are processed normally.

<a id="activemq-broker"></a>
## <span style="color:hsl(223,80%,58%)">12. 🖥️ <a name="h-12-activemq-broker"><img src="images/icons/heading/README/12-activemq-broker.svg" height="36" align="middle" alt="ActiveMQ broker"></a></span>

| Thing                 | Value                                                                                |
|-----------------------|--------------------------------------------------------------------------------------|
| Broker (OpenWire/JMS) | `tcp://localhost:61616` — user `admin` / `admin`                                     |
| Web console           | <http://localhost:8161/admin/> — `admin` / `admin`                                   |
| Topic                 | `VirtualTopic.orders`                                                                |
| Image                 | `apache/activemq:6.3.2` (latest stable as of Sep 2026)                               |
| Broker config         | `broker/activemq.xml` (per-queue DLQ strategy, client authentication)                |
| Console access        | `broker/jetty-security.xml` (admits requests arriving through Docker's port mapping) |

![messaging-broker-gui.png](images/messaging-broker-gui.png)

What the compose file sets up around the 6.3 image:

<ul>

- **Image name** — ActiveMQ Classic images are published as `apache/activemq` now; `apache/activemq-classic` stopped at 6.2.0.
- **Authentication** — the broker rejects wrong credentials ([`JMSSecurityException`][JMSSecurityException]). The image's entrypoint would add an authentication plugin to `conf/activemq.xml` itself, but it can't edit a bind-mounted file, so `broker/activemq.xml` declares the plugin. It reads the `ACTIVEMQ_CONNECTION_USER` / `ACTIVEMQ_CONNECTION_PASSWORD` values the entrypoint writes to `credentials.properties`.
- **Data volume owner** — 6.3 runs as the non-root user `activemq`. On a volume written by an older root-run image it can't open the KahaDB lock and waits forever in "slave mode", so the one-shot `activemq-data-owner` service `chown`s the volume before the broker starts.
- **Console access** — 6.3's console only admits `127.0.0.1`, and requests through Docker's port mapping come from the Docker gateway, so they got `403`. `broker/jetty-security.xml` admits the private ranges too, and both ports are published on `127.0.0.1` only.

</ul>

Watch the topics in the console under **Topics** — enqueued/dequeued counters move as you publish. Start the consumer first: topic messages are not retained for subscribers that aren't connected. Queues (worker, quote, DLQ) are browsable under **Queues**, message bodies included.

<a id="configuration"></a>
## <span style="color:hsl(0,80%,58%)">13. ⚙️ <a name="h-13-configuration"><img src="images/icons/heading/README/13-configuration.svg" height="36" align="middle" alt="Configuration"></a></span>

Overridable via env vars (12-factor style):

| Env var                               | Default                 | Used by |
|---------------------------------------|-------------------------|---------|
| `ACTIVEMQ_BROKER_URL`                 | `tcp://localhost:61616` | both    |
| `ACTIVEMQ_USER` / `ACTIVEMQ_PASSWORD` | `admin` / `admin`       | both    |

Destination names live under `app.topics.*` / `app.queues.*`, worker concurrency under `app.listener.worker-concurrency`, and the DLQ demo switch under `app.listener.fail-seq-multiple` — all in each module's `application.yml`.

<a id="insomnia"></a>
## <span style="color:hsl(138,80%,58%)">14. 🤝 <a name="h-14-insomnia"><img src="images/icons/heading/README/14-insomnia.svg" height="36" align="middle" alt="Insomnia"></a></span>

Import `insomnia-collection.json` — one request per event type, the bulk burst, the quote request-reply, plus health checks for both modules.

<a id="observability"></a>
## <span style="color:hsl(275,80%,58%)">📊 <a name="h-00-observability"><img src="images/icons/heading/README/00-observability.svg" height="36" align="middle" alt="Observability"></a></span>

Actuator on both modules: `/actuator/health`, `/actuator/metrics`, `/actuator/prometheus`.

---

<a id="activemq-deep-dive"></a>
# <span style="color:hsl(53,80%,50%)">ActiveMQ Deep Dive</span>

Reference half of this README — everything you need to reason about ActiveMQ Classic, with diagrams. Each section stands alone; skim the diagrams first, read the prose when needed. (See [Table of Contents](#table-of-contents) at the top for the full section list.)

---

<a id="1-what-is-activemq"></a>
## <span style="color:hsl(190,80%,58%)">1. 💡 <a name="h-01-what-is-activemq"><img src="images/icons/heading/README/01-what-is-activemq.svg" height="36" align="middle" alt="What is ActiveMQ"></a></span>

ActiveMQ is a **message broker**: a server that sits between applications and moves messages from producers to consumers so the two sides never talk directly. Decoupling in three dimensions:

- **Space** — producer doesn't know who consumes, or how many.
- **Time** — consumer may be down; queue holds the message until it returns.
- **Load** — burst of 10k messages doesn't crash a consumer that processes 100/s; the queue absorbs the spike.

```mermaid
flowchart LR
    p1[Producer A] --> b((ActiveMQ<br/>Broker))
    p2[Producer B] --> b
    b --> c1[Consumer X]
    b --> c2[Consumer Y]
    b --> c3[Consumer Z]
```

Two products share the name:

|             | ActiveMQ **Classic** (this project)    | ActiveMQ **Artemis**       |
|-------------|----------------------------------------|----------------------------|
| Lineage     | Original codebase (2004+)              | HornetQ donation, next-gen |
| Threading   | Thread-per-connection oriented         | Reactor / async core       |
| Persistence | KahaDB journal                         | Own append-only journal    |
| Protocols   | OpenWire native; STOMP, AMQP, MQTT, WS | Same set, AMQP first-class |
| Future      | Maintenance + steady releases          | Where new features land    |

ActiveMQ implements **JMS** (Jakarta Messaging) — the Java standard API for messaging — so application code depends on `jakarta.jms.*` interfaces, not on ActiveMQ classes. Swap the broker, keep the code.

---
<a id="2-broker-architecture"></a>
## <span style="color:hsl(328,80%,58%)">2. 🏗️ <a name="h-02-broker-architecture"><img src="images/icons/heading/README/02-broker-architecture.svg" height="36" align="middle" alt="Broker architecture"></a></span>

```mermaid
flowchart TB
    subgraph clients["Clients"]
        prod[Producers]
        cons[Consumers]
    end
    subgraph broker["ActiveMQ Classic broker (JVM)"]
        subgraph transports["Transport connectors"]
            ow["OpenWire :61616"]
            amqp["AMQP :5672"]
            stomp["STOMP :61613"]
            mqtt["MQTT :1883"]
            ws["WebSocket :61614"]
        end
        core["Broker core<br/>(dispatch, security, policies)"]
        subgraph dests["Destinations"]
            q1[["queue: orders"]]
            t1(("topic: events"))
        end
        store[("KahaDB<br/>persistence store")]
        jmx["JMX MBeans"]
        web["Web console :8161"]
    end
    prod --> ow --> core
    cons --> ow
    core --> q1
    core --> t1
    q1 <--> store
    t1 <--> store
    core --- jmx
    jmx --- web
```

Key pieces:

- **Transport connectors** — one broker, many wire protocols. JVM clients use **OpenWire** (fastest, full feature set). Cross-language clients use AMQP/STOMP/MQTT. The URL `tcp://localhost:61616` in `application.yml` is the OpenWire connector — the only one this project's `broker/activemq.xml` enables, as in 6.3's default config.
- **Broker core** — routing, security (authentication/authorization plugins), per-destination policies (memory limits, DLQ strategy, prefetch defaults).
- **Destinations** — named queues and topics, created on demand by default (first producer/consumer creates them — that's why the project needs zero broker config).
- **Persistence store** — messages marked persistent survive broker restart (see §11).
- **JMX + web console** — every queue/topic/connection is an MBean; the console at :8161 is a UI over them.

---

<a id="3-destinations-queues"></a>
## <span style="color:hsl(105,80%,58%)">3. 📦 <a name="h-03-destinations-queues"><img src="images/icons/heading/README/03-destinations-queues.svg" height="36" align="middle" alt="Destinations: queues"></a></span>

**Point-to-point.** Each message is delivered to **exactly one** consumer, no matter how many are attached. Undelivered messages wait — minutes or days — until someone consumes or they expire.

```mermaid
flowchart LR
    p[Producer] -->|"m1, m2, m3, m4"| q[["queue: work"]]
    q -->|"m1, m4"| c1[Consumer 1]
    q -->|m2| c2[Consumer 2]
    q -->|m3| c3[Consumer 3]
```

Properties:

- **Retention** — messages stay until consumed, expired (TTL), or purged. A queue is a buffer.
- **Competing consumers** — multiple consumers on one queue split the messages (see §8). This is *the* horizontal-scaling primitive for work processing.
- **Browsable** — you can look at pending messages (web console → Queues → click message; or JMS [`QueueBrowser`][QueueBrowser]) without consuming them.
- **Ordering** — FIFO as enqueued, but competing consumers can complete out of order. Strict ordering needs a single consumer or message groups (§13).

Use for: task distribution, order processing, anything where each unit of work must be handled once.

---

<a id="4-destinations-topics"></a>
## <span style="color:hsl(243,80%,58%)">4. 📣 <a name="h-04-destinations-topics"><img src="images/icons/heading/README/04-destinations-topics.svg" height="36" align="middle" alt="Destinations: topics"></a></span>

**Publish/subscribe.** Each message is delivered to **every** subscriber that is connected at publish time. Subscribers do not compete — they each get a full copy.

```mermaid
flowchart LR
    p[Publisher] -->|m1| t(("topic: price.updates"))
    t -->|"copy of m1"| s1[Subscriber A]
    t -->|"copy of m1"| s2[Subscriber B]
    t -->|"copy of m1"| s3[Subscriber C]
    s4["Subscriber D<br/>offline"]
    t -.->|"nothing — was offline"| s4
```

Properties:

- **No retention** — a topic is a broadcast, not a buffer. Offline at publish time → message missed forever (unless the subscription is *durable*, §9).
- **No browsing** — nothing is stored, so the console shows only counters.
- **Adding consumers duplicates work** — two subscribers running the same code both process every message. That's why this project keeps topic listener concurrency at 1.

Use for: event notification, cache invalidation, live feeds — anything where "whoever cares right now should hear this".

**The one-slide summary:**

```mermaid
flowchart TB
    subgraph queue["QUEUE — divide the work"]
        qm["message"] --> qc1[consumer]
        qm -.->|"only ONE gets it"| qc2[consumer]
    end
    subgraph topic["TOPIC — broadcast the news"]
        tm["message"] --> tc1[subscriber]
        tm -->|"EVERYONE gets it"| tc2[subscriber]
    end
```

---

<a id="5-anatomy-of-a-message"></a>
## <span style="color:hsl(20,80%,58%)">5. ✉️ <a name="h-05-anatomy-of-a-message"><img src="images/icons/heading/README/05-anatomy-of-a-message.svg" height="36" align="middle" alt="Anatomy of a message"></a></span>

```mermaid
flowchart TB
    subgraph msg["JMS Message"]
        subgraph headers["Headers (fixed, set by provider/producer)"]
            h1["JMSMessageID — unique id"]
            h2["JMSDestination — queue/topic"]
            h3["JMSDeliveryMode — PERSISTENT or NON_PERSISTENT"]
            h4["JMSTimestamp, JMSExpiration, JMSPriority 0-9"]
            h5["JMSCorrelationID, JMSReplyTo — request/reply"]
        end
        subgraph props["Properties (free-form key-value)"]
            p1["messageId = uuid (ours)"]
            p2["_event = order-created (converter type id)"]
            p3["seq = 42 (ours, bulk demo)"]
        end
        subgraph body["Body (one of five types)"]
            b1["TextMessage — String (JSON here)"]
            b2["BytesMessage / MapMessage / ObjectMessage / StreamMessage"]
        end
    end
```

Details worth knowing:

- **Properties are for routing and filtering** — selectors (§13) can only see headers + properties, never the body. That's why the type id (`_event`) travels as a property, not inside the JSON.
- **`JMSDeliveryMode`** — `PERSISTENT` (default): broker writes to KahaDB before acking the producer; survives restart. `NON_PERSISTENT`: memory only, faster, lost on broker crash.
- **`JMSExpiration`** — set via producer TTL. Expired messages are dropped (or sent to DLQ depending on policy).
- **`JMSPriority`** — 0–9; broker makes a best effort to deliver higher priority first.
- **`JMSCorrelationID` + `JMSReplyTo`** — the request/reply pattern over messaging: send with `JMSReplyTo=tempQueue`, responder copies your `JMSMessageID` into `JMSCorrelationID` of the answer.

---

<a id="6-message-consumption-prefetch-and-dispatch"></a>
## <span style="color:hsl(158,80%,58%)">6. ⚡ <a name="h-06-message-consumption-prefetch-and-dispatch"><img src="images/icons/heading/README/06-message-consumption-prefetch-and-dispatch.svg" height="36" align="middle" alt="Message consumption: prefetch and dispatch"></a></span>

ActiveMQ **pushes** messages to consumers (unlike Kafka's pull). To keep pipelines full, it pushes ahead of consumption — the **prefetch buffer**.

```mermaid
sequenceDiagram
    participant B as Broker
    participant C as Consumer (prefetch=1000)
    B->>C: dispatch m1..m1000 (fills prefetch window)
    C->>C: process m1
    C->>B: ack m1
    B->>C: dispatch m1001 (window slides)
    C->>C: process m2
    C->>B: ack m2
    B->>C: dispatch m1002
```

- Default prefetch: **1000** for queues, very large for topics.
- **Trade-off**: big prefetch = throughput (no round-trip per message); small prefetch = fairness. With prefetch 1000 and two consumers, the first may grab 1000 while the second sits idle — for slow tasks set prefetch to 1 so each consumer takes one at a time.
- Configure per connection URL (`tcp://host:61616?jms.prefetchPolicy.queuePrefetch=1`) or per destination.
- The even split over the six worker consumers (§8) works because messages arrived faster than processing and the broker dealt them across the consumers in turn.

---

<a id="7-acknowledgement-modes-and-transactions"></a>
## <span style="color:hsl(295,80%,58%)">7. ✅ <a name="h-07-acknowledgement-modes-and-transactions"><img src="images/icons/heading/README/07-acknowledgement-modes-and-transactions.svg" height="36" align="middle" alt="Acknowledgement modes and transactions"></a></span>

A message is only *gone* from the broker when acknowledged. Who acks, and when, defines your delivery guarantee:

| Mode                  | Who acks                              | Guarantee                                   | Notes                                                                                                                                                                                                                                                 |
|-----------------------|---------------------------------------|---------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `AUTO_ACKNOWLEDGE`    | Provider, as the message is delivered | At-most-once in Spring's listener container | JMS default. A plain JMS [`MessageListener`][MessageListener] gets the message again when `onMessage` throws; Spring's [`DefaultMessageListenerContainer`][DefaultMessageListenerContainer] acks *before* your method runs, so nothing is redelivered |
| `CLIENT_ACKNOWLEDGE`  | Your code (`message.acknowledge()`)   | At-least-once                               | Acks *all* messages consumed so far in the session                                                                                                                                                                                                    |
| `DUPS_OK_ACKNOWLEDGE` | Provider, lazily in batches           | At-least-once, dups likely                  | Fastest, use when idempotent                                                                                                                                                                                                                          |
| Transacted session    | `session.commit()`                    | All-or-nothing batch                        | Rollback ⇒ everything redelivered. **Spring Boot's default for [`@JmsListener`][JmsListener] containers**                                                                                                                                             |

```mermaid
flowchart TB
    d["broker dispatches message"] --> l["listener runs"]
    l -->|"returns normally"| a["ACK — broker deletes message"]
    l -->|throws| r["NO ACK — redelivery counter++"]
    r --> rd{"redeliveries <= max?"}
    rd -->|yes| d
    rd -->|no| dlq[["ActiveMQ.DLQ"]]
```

This project runs with Boot's default: no transaction manager and `spring.jms.listener.session.transacted` unset, so [`DefaultJmsListenerContainerFactoryConfigurer`][DefaultJmsListenerContainerFactoryConfigurer] makes every listener session transacted. The session commits when the listener method returns and rolls back when it throws, which is what turns an exception into redelivery and, eventually, `DLQ.<queue>` (§12).

**Exactly-once does not exist** over the wire — you get at-least-once plus an idempotent consumer (dedupe on `JMSMessageID`/business key), or transactions within one broker. Design consumers to tolerate duplicates.

---

<a id="8-competing-consumers-and-round-robin"></a>
## <span style="color:hsl(73,80%,58%)">8. 🔁 <a name="h-08-competing-consumers-and-round-robin"><img src="images/icons/heading/README/08-competing-consumers-and-round-robin.svg" height="36" align="middle" alt="Competing consumers and round-robin"></a></span>

The scaling pattern this project demos with the bulk endpoint. N consumers on one queue; the broker distributes messages among them — with equal prefetch and processing speed, effectively **round-robin**.

```mermaid
flowchart LR
    p["Producer<br/>100 msgs"] --> q[["queue"]]
    q -->|"m1, m4, m7 … (~34)"| c1["consumer thread 1"]
    q -->|"m2, m5, m8 … (~33)"| c2["consumer thread 2"]
    q -->|"m3, m6, m9 … (~33)"| c3["consumer thread 3"]
```

- Scale out = add consumers; scale in = remove them. Broker rebalances automatically, nothing to configure.
- A slow consumer naturally receives less (its prefetch window stays full) — poor man's load-aware routing.
- Ordering across consumers is **lost** — see message groups (§13) when a sub-stream must stay ordered.
- In Spring this is one line: listener container `concurrency = "3-3"` (three sessions competing on the same queue).

Measured in this project (20-message burst over six consumers, workerA and workerB with three each): every consumer got every sixth message, so seqs arrive in runs of three per worker (`1–3 → workerB, 4–6 → workerA, …`).

---

<a id="9-durable-subscriptions"></a>
## <span style="color:hsl(210,80%,58%)">9. 📌 <a name="h-09-durable-subscriptions"><img src="images/icons/heading/README/09-durable-subscriptions.svg" height="36" align="middle" alt="Durable subscriptions"></a></span>

Plain topic subscribers miss messages published while they're offline. A **durable subscription** makes the broker remember the subscriber and buffer what it missed.

```mermaid
sequenceDiagram
    participant P as Publisher
    participant B as Broker
    participant S as Durable subscriber (clientId=app1, name=sub1)
    S->>B: subscribe (durable)
    B-->>S: m1
    S--xB: disconnects
    P->>B: publish m2, m3
    Note over B: m2, m3 stored for app1/sub1
    S->>B: reconnects with same clientId+name
    B-->>S: m2, m3 (catch-up)
```

- Identity = `clientId` + subscription name. Reconnect with the same pair → resume; different pair → new subscription, history lost.
- One active consumer per durable subscription (classic limitation) — you can't compete on one. That's exactly the problem **virtual topics** solve (§10): queue semantics per subscriber group, so groups can both catch up *and* scale out.
- JMS 2.0 "shared durable subscriptions" allow competing, but virtual topics remain the idiomatic ActiveMQ Classic answer.

---

<a id="10-virtual-topics"></a>
## <span style="color:hsl(348,80%,58%)">10. 🪄 <a name="h-10-virtual-topics"><img src="images/icons/heading/README/10-virtual-topics.svg" height="36" align="middle" alt="Virtual topics"></a></span>

The best of both worlds and the core trick of this project's round-robin demo. Publish **once** to a topic; consume from **queues**.

```mermaid
flowchart LR
    p[Publisher] -->|"1 message"| vt(("topic:<br/>VirtualTopic.orders"))
    vt -->|copy| qa[["queue:<br/>Consumer.workerA.VirtualTopic.orders"]]
    vt -->|copy| qb[["queue:<br/>Consumer.workerB.VirtualTopic.orders"]]
    qa --> a1[consumer]
    qa --> a2[consumer]
    qa --> a3[consumer]
    qb --> b1[consumer]
    qb --> b2[consumer]
    qb --> b3[consumer]
```

How it works — **pure naming convention, zero broker config**:

1. Publisher sends to a topic named `VirtualTopic.<name>`.
2. Broker intercepts and copies each message into every queue matching `Consumer.<group>.VirtualTopic.<name>` that exists (a queue exists as soon as one consumer subscribed to it).
3. Each group queue behaves like a normal queue: retention, browsing, DLQ, competing consumers.

What each layer gives you:

| Layer                      | Semantics                | Kafka analogy                    |
|----------------------------|--------------------------|----------------------------------|
| `VirtualTopic.orders`      | fan-out to all groups    | the topic                        |
| `Consumer.workerA.*` queue | group gets every message | consumer group A                 |
| 3 consumers on that queue  | round-robin work sharing | partitions consumed within group |

Gotchas:

- Names are magic: default prefixes `VirtualTopic.` and `Consumer.` are configurable broker-side but the convention is the API.
- A group that has *never* connected gets nothing retroactively — the queue must exist (first consumer creates it) before messages are copied in.
- Copies are independent: workerA nacking a message into DLQ doesn't affect workerB's copy.
- Group queues outlive their consumers: once `Consumer.<group>.VirtualTopic.<name>` exists it gets a copy of every message, consumer or not. This project once used separate `Consumer.workerA.*` / `Consumer.workerB.*` queues; a broker volume from that time still had 43 messages piling up in each of them. Delete retired group queues in the console.

---

<a id="11-persistence-kahadb"></a>
## <span style="color:hsl(125,80%,58%)">11. 💾 <a name="h-11-persistence-kahadb"><img src="images/icons/heading/README/11-persistence-kahadb.svg" height="36" align="middle" alt="Persistence: KahaDB"></a></span>

Where persistent messages live between arrival and ack. KahaDB is a **write-ahead journal + index**, purpose-built for messaging (append-heavy, delete-on-ack).

```mermaid
flowchart LR
    subgraph broker["Broker"]
        cache["memory cache<br/>(hot messages)"]
    end
    subgraph kahadb["KahaDB directory"]
        j1["db-1.log (32MB journal)"]
        j2["db-2.log"]
        j3["db-N.log — append only"]
        idx["db.data — B-tree index<br/>(msgId to journal location)"]
    end
    producer -->|"persistent send"| broker
    broker -->|"append (sequential IO)"| j3
    broker --> cache
    cache -->|dispatch| consumer
    consumer -->|ack| broker
    broker -->|"mark deleted in index"| idx
```

- **Send path**: persistent message → appended to current journal file → fsync (configurable) → producer gets ack. Sequential writes = fast even on spinning disks.
- **Ack path**: message marked consumed in the index; journal files whose messages are *all* consumed are garbage-collected whole. One stuck message in a 32MB file keeps the entire file alive — a classic "why is my disk full" incident.
- Non-persistent messages skip the journal (memory, spill to temp store under pressure).
- The docker volume `activemq-data` in this project's compose file is exactly this directory — broker restarts keep queue contents.

---

<a id="12-redelivery-and-dead-letter-queues"></a>
## <span style="color:hsl(263,80%,58%)">12. ☠️ <a name="h-12-redelivery-and-dead-letter-queues"><img src="images/icons/heading/README/12-redelivery-and-dead-letter-queues.svg" height="36" align="middle" alt="Redelivery and dead-letter queues"></a></span>

When a listener throws, the message is redelivered; when it keeps failing, it's parked in a **dead-letter queue** instead of poisoning the consumer forever.

```mermaid
flowchart LR
    q[["queue: work"]] --> c[Consumer]
    c -->|"exception #1..6"| q
    c -->|"exception #7 — maxRedeliveries exceeded"| dlq[["ActiveMQ.DLQ"]]
    dlq --> ops["operator: inspect in console,<br/>fix cause, move back or discard"]
```

- Two halves, two places. The **client** decides when to give up: its [`RedeliveryPolicy`][RedeliveryPolicy] defaults to 6 redeliveries, 1s apart (this project: 3, with 0.5s/1s/2s backoff). The **broker** decides where the message goes: by default the shared `ActiveMQ.DLQ`; an `individualDeadLetterStrategy` gives each queue its own (`ActiveMQ.DLQ.Queue.work` by default, `DLQ.work` with this project's prefix), and also decides whether non-persistent and expired messages are dead-lettered (expired ones are, by default).
- Redelivered messages carry `JMSRedelivered=true` and `JMSXDeliveryCount` — consumers can branch on it ("third attempt → log loudly").
- DLQ is a normal queue: browsable, consumable — build a small "retry" tool or use the console's Move operation.
- **Poison message** = message that always fails (bad JSON, impossible state). Without DLQ it would loop forever, blocking everything behind it at prefetch 1.

---

<a id="13-selectors-exclusive-consumers-message-groups"></a>
## <span style="color:hsl(40,80%,58%)">13. 🎯 <a name="h-13-selectors-exclusive-consumers-message-groups"><img src="images/icons/heading/README/13-selectors-exclusive-consumers-message-groups.svg" height="36" align="middle" alt="Selectors, exclusive consumers, message groups"></a></span>

Three routing refinements, all consumer-side:

**Selectors** — SQL92-ish filter over headers/properties. Broker delivers only matching messages.

```java
@JmsListener(destination = "orders", selector = "region = 'EU' AND amount > 100")
```

```mermaid
flowchart LR
    q[["queue: orders"]] -->|"region='EU'"| eu[EU consumer]
    q -->|"region='US'"| us[US consumer]
```

Caution: a queue with selective consumers can strand messages nobody selects.

**Exclusive consumer** — many connected, broker picks one to receive *everything*; on its death the next takes over. Cheap active/passive failover with strict ordering.

```java
// destination: work?consumer.exclusive=true
```

**Message groups** — ordered sub-streams inside a shared queue. Set `JMSXGroupID`; all messages of one group go to one consumer (sticky), different groups spread across consumers.

```mermaid
flowchart LR
    p[Producer] --> q[["queue"]]
    q -->|"JMSXGroupID=order-1 (all)"| c1[consumer 1]
    q -->|"JMSXGroupID=order-2 (all)"| c2[consumer 2]
    q -->|"JMSXGroupID=order-3 (all)"| c1
```

Per-order strict ordering **and** horizontal scaling — same idea as Kafka partition keys.

---

<a id="14-scheduled-and-delayed-delivery"></a>
## <span style="color:hsl(178,80%,58%)">14. ⏰ <a name="h-14-scheduled-and-delayed-delivery"><img src="images/icons/heading/README/14-scheduled-and-delayed-delivery.svg" height="36" align="middle" alt="Scheduled and delayed delivery"></a></span>

Broker-side timer (enable with `schedulerSupport="true"`). Producer stamps delay properties; broker holds the message and enqueues at the right moment.

| Property                                        | Meaning                         |
|-------------------------------------------------|---------------------------------|
| `AMQ_SCHEDULED_DELAY`                           | deliver after N ms              |
| `AMQ_SCHEDULED_PERIOD` + `AMQ_SCHEDULED_REPEAT` | redeliver every period, N times |
| `AMQ_SCHEDULED_CRON`                            | cron expression                 |

```mermaid
sequenceDiagram
    participant P as Producer
    participant S as Broker scheduler store
    participant Q as Queue
    participant C as Consumer
    P->>S: send (AMQ_SCHEDULED_DELAY=60000)
    Note over S: held 60s
    S->>Q: enqueue at T+60s
    Q->>C: dispatch
```

Use for: retry-with-backoff queues, reminder events, SLA timers. (The console's **Scheduled** tab lists held messages.)

---

<a id="15-memory-limits-and-flow-control"></a>
## <span style="color:hsl(315,80%,58%)">15. 🚦 <a name="h-15-memory-limits-and-flow-control"><img src="images/icons/heading/README/15-memory-limits-and-flow-control.svg" height="36" align="middle" alt="Memory limits and flow control"></a></span>

The broker protects itself from fast producers + slow consumers with a hierarchy of limits:

```mermaid
flowchart TB
    su["systemUsage"]
    su --> mu["memoryUsage — heap for messages (e.g. 70%)"]
    su --> st["storeUsage — max KahaDB disk (e.g. 100GB)"]
    su --> tu["tempUsage — spill space for non-persistent"]
    mu --> pd["per-destination memoryLimit (e.g. 10MB per queue)"]
    pd -->|"limit hit"| pfc{"producer flow control"}
    pfc -->|"on (default)"| block["producer send() BLOCKS until space"]
    pfc -->|off| spool["messages spool to disk, producers keep going"]
```

- **Producer flow control on** (default): a full queue back-pressures producers — `send()` blocks. Great for keeping the system honest, surprising when your REST thread hangs because a consumer died.
- **Flow control off**: broker pages messages to disk; producers stay fast until *disk* limits hit.
- Symptoms to recognize: producers mysteriously freezing → check destination memory limit and consumer health first.

---

<a id="16-high-availability-and-networks-of-brokers"></a>
## <span style="color:hsl(93,80%,58%)">16. 🛡️ <a name="h-16-high-availability-and-networks-of-brokers"><img src="images/icons/heading/README/16-high-availability-and-networks-of-brokers.svg" height="36" align="middle" alt="High availability and networks of brokers"></a></span>

**Master/slave (shared store)** — the classic HA pair. Both brokers point at the same KahaDB; whoever holds the file lock is master, the other waits. Clients use a failover URL and reconnect automatically.

```mermaid
flowchart LR
    client["client<br/>failover:(tcp://b1:61616,tcp://b2:61616)"]
    m["broker 1 — MASTER<br/>(holds KahaDB lock)"]
    s["broker 2 — SLAVE<br/>(blocked on lock)"]
    disk[("shared KahaDB<br/>(NFS/SAN/JDBC)")]
    client --> m
    m --> disk
    s -.->|"waiting for lock"| disk
    m -. "crash: lock released,<br/>slave becomes master" .-> s
```

**Network of brokers** — scale *out*: brokers interconnect and forward messages to where the consumers are (store-and-forward). Used for geographic distribution or sheer connection count.

```mermaid
flowchart LR
    subgraph dc1["DC 1"]
        p[producers] --> b1((broker 1))
    end
    subgraph dc2["DC 2"]
        b2((broker 2)) --> c[consumers]
    end
    b1 ==>|"network connector<br/>(demand forwarding)"| b2
```

Rule of thumb: messages flow **toward demand** — a broker only forwards a queue's messages when the remote broker has consumers for it.

---

<a id="17-spring-boot-integration-model"></a>
## <span style="color:hsl(230,80%,58%)">17. 🌱 <a name="h-17-spring-boot-integration-model"><img src="images/icons/heading/README/17-spring-boot-integration-model.svg" height="36" align="middle" alt="Spring Boot integration model"></a></span>

What `spring-boot-starter-activemq` wires for you, and how the pieces in this repo connect:

```mermaid
flowchart TB
    subgraph publisher["Publisher app"]
        ctrl[EventController] --> svc[EventPublisherService]
        svc --> jt[JmsTemplate]
        jt --> conv1["JacksonJsonMessageConverter<br/>(from activemq-common)"]
        jt --> cf1[ConnectionFactory]
    end
    subgraph consumer["Consumer app"]
        ann["@JmsListener methods"] --> lc["Listener containers<br/>(topic factory / queueListenerFactory)"]
        lc --> conv2["JacksonJsonMessageConverter"]
        lc --> cf2[ConnectionFactory]
    end
    cf1 --> broker((ActiveMQ<br/>:61616))
    broker --> cf2
```

- **[`ConnectionFactory`][ConnectionFactory]** — auto-configured from `spring.activemq.*` properties. Production tip: wrap in a pooled factory (`spring.activemq.pool.enabled=true` with the pooled-jms dependency) — creating raw connections per send is expensive.
- **[`JmsTemplate`][JmsTemplate]** — thread-safe sender; `convertAndSend(dest, obj, postProcessor)` runs the object through the [`MessageConverter`][MessageConverter] bean and lets the post-processor stamp properties (our `messageId`, `seq`).
- **[`@JmsListener`][JmsListener]** — each annotation gets a listener container from a factory. The container owns sessions/consumers (concurrency), invokes your method, acks on normal return, triggers redelivery on exception. Three factories in this project: the default one (topic mode, concurrency 1), `queueListenerFactory` (queue mode; each worker listener asks for concurrency 3) and `durableTopicListenerFactory` (durable topic subscription on its own connection with a `clientId`).
- **`MessageConverter`** — single bean shared by both directions; the `_event` type-id property maps records without leaking Java class names into the wire format.
- **`pub-sub-domain`** — the yml switch that decides whether unadorned destinations mean topics or queues; a container factory can override it (exactly what `queueListenerFactory` does).

---

<a id="18-monitoring-console-jmx-advisory-topics"></a>
## <span style="color:hsl(8,80%,58%)">18. 📊 <a name="h-18-monitoring-console-jmx-advisory-topics"><img src="images/icons/heading/README/18-monitoring-console-jmx-advisory-topics.svg" height="36" align="middle" alt="Monitoring: console, JMX, advisory topics"></a></span>

**Web console** (`:8161/admin`) — Queues (pending/enqueued/dequeued, browse bodies, purge, move), Topics (counters only), Subscribers (durable subs), Connections, Scheduled, Send (inject test messages by hand).

**JMX** — every destination and connection is an MBean (`jconsole` → `org.apache.activemq` domain). The numbers that matter:

| Metric                           | Smell when…                                 |
|----------------------------------|---------------------------------------------|
| `QueueSize`                      | grows steadily → consumers dead or too slow |
| `ConsumerCount`                  | 0 on a queue that should have workers       |
| `EnqueueCount` vs `DequeueCount` | diverging → backlog forming                 |
| `MemoryPercentUsage`             | near 100 → producer flow control imminent   |
| `ExpiredCount`                   | messages dying of TTL unnoticed             |

**Advisory topics** — the broker narrates its own life on `ActiveMQ.Advisory.*` topics: consumer started/stopped, queue created, message DLQ'd, slow consumer detected. Subscribe like any topic — free building block for ops tooling.

```mermaid
flowchart LR
    b((broker)) -->|"ActiveMQ.Advisory.Consumer.Queue.work"| mon[monitoring app]
    b -->|"ActiveMQ.Advisory.MessageDLQd.*"| alert[alerting]
```

---

<a id="19-activemq-vs-kafka-vs-rabbitmq"></a>
## <span style="color:hsl(145,80%,58%)">19. ⚖️ <a name="h-19-activemq-vs-kafka-vs-rabbitmq"><img src="images/icons/heading/README/19-activemq-vs-kafka-vs-rabbitmq.svg" height="36" align="middle" alt="ActiveMQ vs Kafka vs RabbitMQ"></a></span>

|                        | ActiveMQ Classic                          | Kafka                                                    | RabbitMQ                         |
|------------------------|-------------------------------------------|----------------------------------------------------------|----------------------------------|
| Model                  | JMS broker (queues + topics)              | Distributed **log** (partitions, offsets)                | AMQP broker (exchanges → queues) |
| Message after consume  | Deleted on ack                            | **Retained** (retention window); consumers track offsets | Deleted on ack                   |
| Replay old messages    | No (gone once acked)                      | Yes — rewind offset                                      | No                               |
| Fan-out + work sharing | Virtual topics                            | Consumer groups (native)                                 | Exchange bound to N queues       |
| Ordering               | Per queue; message groups for keyed order | Per partition (key → partition)                          | Per queue                        |
| Throughput ceiling     | Tens of thousands msg/s                   | Millions msg/s (sequential log, zero-copy)               | Hundreds of thousands            |
| Latency                | Low (push)                                | Low-ish (batched pull)                                   | Low (push)                       |
| Protocol               | OpenWire/JMS + AMQP/STOMP/MQTT            | Custom binary                                            | AMQP 0-9-1                       |
| Delayed/scheduled msgs | Built-in scheduler                        | Not built-in                                             | Plugin / TTL+DLX tricks          |
| Best fit               | JMS shops, task queues, req/reply         | Event streaming, replay, big pipelines                   | Complex routing, multi-protocol  |

The virtual-topic pattern in this repo is ActiveMQ speaking Kafka's dialect: `VirtualTopic.orders` ≈ Kafka topic, group queue ≈ consumer group, competing consumers ≈ partition consumption — minus replay, because queues delete on ack.

---

<a id="20-how-this-project-maps-to-all-of-the-above"></a>
## <span style="color:hsl(283,80%,58%)">20. 🗺️ <a name="h-20-how-this-project-maps-to-all-of-the-above"><img src="images/icons/heading/README/20-how-this-project-maps-to-all-of-the-above.svg" height="36" align="middle" alt="How this project maps to all of the above"></a></span>

| Concept (section)               | Where it lives in this repo                                                                                      |
|---------------------------------|------------------------------------------------------------------------------------------------------------------|
| Plain topic subscribers (§4)    | direct subscriber on `VirtualTopic.orders`: `OrderCreatedEventListeners`                                         |
| Typed messages, properties (§5) | `_event` type id, `messageId`, `seq` properties; JSON [`TextMessage`][TextMessage]                               |
| Push + prefetch (§6)            | defaults; visible in the even spread over six worker consumers                                                   |
| Transactions / redelivery (§7)  | Boot's transacted listener sessions + `RedeliveryConfig`; `app.listener.fail-seq-multiple` → `DLQ.<queue>` (§12) |
| Competing consumers (§8)        | `queueListenerFactory`: workerA + workerB, concurrency 3-3 each, on one queue                                    |
| Durable subscriptions (§9)      | `DurableOrderListener` on `durableTopicListenerFactory` (clientId `activemq-consumer`)                           |
| Virtual topics (§10)            | `VirtualTopic.orders` → `Consumer.workers.VirtualTopic.orders` (shared, competing); bulk endpoint                |
| KahaDB (§11)                    | `activemq-data` docker volume                                                                                    |
| Console (§18)                   | compose port 8161; worker queues browsable                                                                       |
| Spring wiring (§17)             | `JmsEventConverterConfig` (common), `QueueListenerConfig` (consumer), `EventPublisherService` (publisher)        |

Experiments to try next, ordered by effort:

1. Run the consumer with `--app.listener.fail-seq-multiple=10` → watch the 0.5s/1s/2s redeliveries, then `DLQ.Consumer.workers.VirtualTopic.orders` fill (§12).
2. Set `?consumer.exclusive=true` on a worker queue destination → observe one thread taking everything (§13).
3. Stamp `JMSXGroupID = orderId` in the bulk publisher → per-order stickiness across the 3 consumers (§13).
4. Add `AMQ_SCHEDULED_DELAY` to one event (enable `schedulerSupport` on the `<broker>` element in `broker/activemq.xml`) → delayed consumption (§14).
5. Stop the consumer, publish a burst, check console: worker queues hold messages (retention), plain topics dropped theirs (§3 vs §4).

<!-- Library classes mentioned above, linked to their source at the versions this project builds with. -->

[CachingConnectionFactory]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-jms/src/main/java/org/springframework/jms/connection/CachingConnectionFactory.java
[ConnectionFactory]: https://github.com/jakartaee/messaging/blob/3.1.0-RELEASE/api/src/main/java/jakarta/jms/ConnectionFactory.java
[DefaultJmsListenerContainerFactoryConfigurer]: https://github.com/spring-projects/spring-boot/blob/v4.1.1/module/spring-boot-jms/src/main/java/org/springframework/boot/jms/autoconfigure/DefaultJmsListenerContainerFactoryConfigurer.java
[DefaultMessageListenerContainer]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-jms/src/main/java/org/springframework/jms/listener/DefaultMessageListenerContainer.java
[DeliveryMode]: https://github.com/jakartaee/messaging/blob/3.1.0-RELEASE/api/src/main/java/jakarta/jms/DeliveryMode.java
[Header]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-messaging/src/main/java/org/springframework/messaging/handler/annotation/Header.java
[JacksonJsonMessageConverter]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-jms/src/main/java/org/springframework/jms/support/converter/JacksonJsonMessageConverter.java
[JmsListener]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-jms/src/main/java/org/springframework/jms/annotation/JmsListener.java
[JMSSecurityException]: https://github.com/jakartaee/messaging/blob/3.1.0-RELEASE/api/src/main/java/jakarta/jms/JMSSecurityException.java
[JmsTemplate]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-jms/src/main/java/org/springframework/jms/core/JmsTemplate.java
[MessageConverter]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-jms/src/main/java/org/springframework/jms/support/converter/MessageConverter.java
[MessageListener]: https://github.com/jakartaee/messaging/blob/3.1.0-RELEASE/api/src/main/java/jakarta/jms/MessageListener.java
[MessagePostProcessor]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-jms/src/main/java/org/springframework/jms/core/MessagePostProcessor.java
[QueueBrowser]: https://github.com/jakartaee/messaging/blob/3.1.0-RELEASE/api/src/main/java/jakarta/jms/QueueBrowser.java
[RedeliveryPolicy]: https://github.com/apache/activemq/blob/activemq-6.2.9/activemq-client/src/main/java/org/apache/activemq/RedeliveryPolicy.java
[TextMessage]: https://github.com/jakartaee/messaging/blob/3.1.0-RELEASE/api/src/main/java/jakarta/jms/TextMessage.java
