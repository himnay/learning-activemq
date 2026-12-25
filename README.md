# <span style="color:hsl(320,80%,58%)">learning-activemq</span>

A small Spring Boot project for learning ActiveMQ Classic. A REST API publishes orders, a separate application consumes them, and between the two you can watch the classic messaging patterns at work: publish/subscribe, shared work queues, request-reply, durable subscriptions, and redelivery with dead-letter queues.

This page explains each idea once, first in general and then in this project's code. It starts with running the project, because the log output makes everything after it easier to follow.

<a id="table-of-contents"></a>
## <span style="color:hsl(98,80%,58%)"><a name="h-00-table-of-contents"><img src="images/icons/heading/README/00-table-of-contents.svg" height="36" align="middle" alt="Table of Contents"></a></span>

**The project**

1. 🏗️ [What does the project do?](#what-does-the-project-do)
2. 🚀 [Quick start](#quick-start)

**Sending and receiving**

3. 💡 [What is a message broker?](#what-is-a-message-broker)
4. 📦 [Queues and topics](#queues-and-topics)
5. ✉️ [What is in a message?](#what-is-in-a-message)
6. 🪄 [Virtual topics: broadcast and share the work](#virtual-topics)
7. ⚡ [Prefetch, concurrency and message order](#prefetch-concurrency-and-order)

**When something goes wrong**

8. ✅ [Acknowledgement and transactions](#acknowledgement-and-transactions)
9. ☠️ [Redelivery and dead-letter queues](#redelivery-and-dead-letter-queues)
10. 👯 [Duplicate messages](#duplicate-messages)
11. 📌 [Durable subscriptions](#durable-subscriptions)
12. 💾 [Persistence: surviving a broker restart](#persistence)

**More patterns**

13. 🤝 [Request-reply](#request-reply)
14. 🎯 [Selectors](#selectors)
15. ⏰ [Delayed delivery](#delayed-delivery)

**Spring and the broker**

16. 🌱 [How Spring connects the pieces](#how-spring-connects-the-pieces)
17. 🏛️ [Inside the broker](#inside-the-broker)
18. 🖥️ [Running and watching the broker](#running-and-watching-the-broker)
19. ⚖️ [ActiveMQ, Kafka or RabbitMQ?](#activemq-kafka-or-rabbitmq)
20. 🧪 [Experiments to try](#experiments-to-try)

---

<a id="what-does-the-project-do"></a>
## <span style="color:hsl(235,80%,58%)">1. 🏗️ <a name="h-01-what-does-the-project-do"><img src="images/icons/heading/README/01-what-does-the-project-do.svg" height="36" align="middle" alt="What does the project do?"></a></span>

Two applications talk to each other only through the broker:

```mermaid
flowchart LR
    client[REST client] -->|"POST /v1/events/orders/bulk"| pub[activemq-publisher :8080]
    client -->|"POST /v1/orders/quote"| pub
    pub -->|"order events"| vt((VirtualTopic.orders))
    vt -->|"plain + durable subscriber"| con[activemq-consumer :8081]
    vt -->|"copy"| wq[["Consumer.workers.<br/>VirtualTopic.orders"]]
    wq -->|"workerA + workerB"| con
    pub <-->|"request and reply"| qq[[orders.quote.queue]]
    qq <--> con
```

| Module               | Port | What it does                                                                                        |
|----------------------|------|-----------------------------------------------------------------------------------------------------|
| `activemq-common`    | none | Shared library: the event records and the JSON converter (`JmsEventConverterConfig`)                |
| `activemq-publisher` | 8080 | REST API. Turns a request into events and publishes them                                            |
| `activemq-consumer`  | 8081 | [`@JmsListener`][JmsListener] methods: two topic subscribers, two queue workers, one quote responder |

The publisher has two endpoints with the same request body, `{"product", "quantity", "amount"}`. The product must not be blank, the numbers must be positive, and anything else gets a `400`.

| Endpoint                              | What happens                                                                                       |
|---------------------------------------|----------------------------------------------------------------------------------------------------|
| `POST /v1/events/orders/bulk?count=N` | Publishes N numbered order events (1 to 1000, default 100) and returns `202` without waiting for a consumer |
| `POST /v1/orders/quote`               | Asks the consumer for a price, waits for the answer and returns `200 {approved, totalPrice, note}` |

All modules inherit from the root POM, which inherits from `super-pom` (Spring Boot 4.1, Java 27).

<a id="quick-start"></a>
## <span style="color:hsl(203,80%,58%)">2. 🚀 <a name="h-02-quick-start"><img src="images/icons/heading/README/02-quick-start.svg" height="36" align="middle" alt="Quick start"></a></span>

You need Java 27, Maven and Docker.

```bash
# 1. Start ActiveMQ. Web console: http://localhost:8161/admin/ (admin/admin)
docker compose up -d

# 2. Build everything. The tests use a broker inside the JVM, not the one from Docker.
mvn clean install

# 3. Start the consumer (terminal 1)
mvn -pl activemq-consumer spring-boot:run

# 4. Start the publisher (terminal 2)
mvn -pl activemq-publisher spring-boot:run

# 5. Publish one order
curl -X POST 'http://localhost:8080/v1/events/orders/bulk?count=1' \
  -H "Content-Type: application/json" \
  -d '{"product": "Laptop", "quantity": 2, "amount": 2499.98}'
```

The consumer logs three lines for that one order:

```text
Consumed order-created from=topic://VirtualTopic.orders id=<uuid> orderId=<uuid> product=Laptop qty=2 amount=2499.98
DURABLE consumed order-created from=topic://VirtualTopic.orders id=<uuid> orderId=<uuid> product=Laptop qty=2
workerA consumed from=queue://Consumer.workers.VirtualTopic.orders seq=1 orderId=<uuid> thread=...
```

Both topic subscribers got the order, but only one of the two workers did. Sections 4 and 6 explain why.

`insomnia-collection.json` holds the same requests for [Insomnia](https://insomnia.rest), plus a health check for each application.

<a id="logs-in-splunk"></a>
### <span style="color:hsl(100,80%,45%)">Logs in Splunk</span>

Every application writes its log to the console as text, and as JSON to its own file in the folder `logs`, for example `logs/activemq-consumer.log`. Splunk can collect these files and make them searchable. The code doesn't know about Splunk.

Splunk starts only when you accept its [General Terms](https://www.splunk.com/en_us/legal/splunk-general-terms.html). If you do, copy `.env.example` to `.env` and remove the `#` before the two settings. Then:

```bash
docker compose up -d splunk        # the first start takes a minute or two
docker compose rm -sfv splunk      # stop it and delete what it has collected
```

Open http://localhost:8000 (`admin` / `observability`), choose "Search & Reporting" and search for `index=services`, or for one application with `index=services service=activemq-consumer`. `index=services level=ERROR` shows only the errors.

Splunk reads the folder `logs` of this repo. `mvn spring-boot:run` always writes there; in all other cases, start the applications in the main folder of the repo, or set `LOG_DIR`. All `learning-*` projects use port 8000 for Splunk, so run it for one project at a time. [learning-observability](https://github.com/himnay/learning-observability#9-logs-in-splunk) explains how it works, and how it is done in production.

---

<a id="what-is-a-message-broker"></a>
## <span style="color:hsl(190,80%,58%)">3. 💡 <a name="h-03-what-is-a-message-broker"><img src="images/icons/heading/README/03-what-is-a-message-broker.svg" height="36" align="middle" alt="What is a message broker?"></a></span>

A message broker is a server that takes messages from one application and hands them to others. The sender (**producer**) and the receiver (**consumer**) never talk directly, which makes them independent in three ways:

- **Who:** the producer doesn't know who consumes its messages, or how many consumers there are.
- **When:** a consumer can be down. A queue keeps its messages until it returns.
- **How fast:** a burst of 10,000 messages doesn't overload a consumer that handles 100 a second. The queue absorbs it.

ActiveMQ implements **JMS** (now called Jakarta Messaging), the standard Java API for messaging. Application code mostly uses `jakarta.jms.*` interfaces, so little of it depends on the broker behind them.

Two products share the name. This project uses **ActiveMQ Classic**, the original code base, which stores messages in a journal called KahaDB. **ActiveMQ Artemis** is a separate code base that grew out of HornetQ, with its own journal and configuration. Documentation for one often doesn't apply to the other.

<a id="queues-and-topics"></a>
## <span style="color:hsl(118,80%,58%)">4. 📦 <a name="h-04-queues-and-topics"><img src="images/icons/heading/README/04-queues-and-topics.svg" height="36" align="middle" alt="Queues and topics"></a></span>

A producer sends to a named **destination**, and there are two kinds. A **queue** divides work: each message goes to one consumer. A **topic** broadcasts news: each message goes to every subscriber.

```mermaid
flowchart LR
    subgraph queue["Queue: divide the work"]
        q[["queue"]] -->|m1| qc1[consumer 1]
        q -->|m2| qc2[consumer 2]
    end
    subgraph topic["Topic: broadcast the news"]
        t(("topic")) -->|"m1, m2"| tc1[subscriber 1]
        t -->|"m1, m2"| tc2[subscriber 2]
    end
```

|                          | Queue                                        | Topic                                                                       |
|--------------------------|----------------------------------------------|-----------------------------------------------------------------------------|
| Who gets a message       | One consumer                                 | Every connected subscriber                                                  |
| Adding a second consumer | Shares the work                              | Repeats the work                                                            |
| Nobody is connected      | Messages wait                                | Messages are lost, except for [durable subscriptions](#durable-subscriptions) |
| Visible in the console   | Yes, waiting messages with their bodies      | No, only counters                                                           |
| Typical use              | Tasks that must be done once                 | Notifications for whoever is interested                                     |

The second row is why the topic listeners in this project have only one consumer each: a second one would process every order twice.

The name of a destination doesn't say which kind it is. In Spring, `spring.jms.pub-sub-domain` decides: `false` means queues (the default), `true` means topics. This project sets it to `true` and creates separate queue-mode beans where it needs queues ([section 16](#how-spring-connects-the-pieces)).

Destinations don't have to be created first. By default the broker creates one as soon as somebody sends to it or listens on it.

<a id="what-is-in-a-message"></a>
## <span style="color:hsl(288,80%,58%)">5. ✉️ <a name="h-05-what-is-in-a-message"><img src="images/icons/heading/README/05-what-is-in-a-message.svg" height="36" align="middle" alt="What is in a message?"></a></span>

A JMS message has three parts:

- **Headers** are the fixed fields defined by JMS, such as `JMSMessageID`, `JMSDestination`, `JMSExpiration` (when the message becomes worthless) and `JMSReplyTo` with `JMSCorrelationID` ([request-reply](#request-reply)).
- **Properties** are your own key-value pairs.
- **The body** is the content. This project sends a `TextMessage` holding JSON.

The broker can read headers and properties, but not the body. That makes properties the right place for anything you want to filter on or see in the console. `EventHeaderPostProcessor`, a [`MessagePostProcessor`][MessagePostProcessor], adds them just before a message is sent:

```java
jmsTemplate.convertAndSend(topic, event, new EventHeaderPostProcessor("order-created", messageId, seq));
```

| Property             | Example              | Set by             | Purpose                                 |
|----------------------|----------------------|--------------------|-----------------------------------------|
| `messageId`          | a UUID               | the post-processor | recognise the message in both logs      |
| `eventType`          | `order-created`      | the post-processor | filter on it                            |
| `source`             | `activemq-publisher` | the post-processor | see who sent it                         |
| `publishedAtEpochMs` | `1784352579427`      | the post-processor | measure how long it waited              |
| `seq`                | `42`                 | the post-processor | position in the burst                   |
| `_event`             | `order-created`      | the converter      | tell the consumer which class to create |

If you know Kafka, these are its producer headers. A listener reads one with [`@Header("seq")`][Header].

### <span style="color:hsl(65,80%,50%)">From Java object to JSON and back</span>

[`JacksonJsonMessageConverter`][JacksonJsonMessageConverter] turns an event into JSON, and on the other side turns the JSON back into an event. For that the consumer has to know which class to create. The converter puts a short **type id** in the `_event` property, and `JmsEventConverterConfig` maps each id to a class:

| `_event`              | Class               | Sent to                 | Fields                                        |
|-----------------------|---------------------|-------------------------|-----------------------------------------------|
| `order-created`       | `OrderCreatedEvent` | `VirtualTopic.orders`   | orderId, product, quantity, amount, createdAt |
| `order-quote-request` | `OrderQuoteRequest` | `orders.quote.queue`    | product, quantity, unitPrice                  |
| `order-quote-reply`   | `OrderQuoteReply`   | a temporary reply queue | approved, totalPrice, note                    |

Because the id is not a class name, either side can rename or move its class without breaking the other.

### <span style="color:hsl(5,80%,58%)">Never let the sender choose the class</span>

A message comes from outside your application. If it can name any class for you to create, an attacker who can send messages may find one that does harm while it is being created.

The best-known case is `ObjectMessage`, whose body is a serialized Java object. ActiveMQ therefore refuses to deserialize classes outside a list of **trusted packages**, and by default that list holds only a few of its own. You extend it with `spring.activemq.packages.trusted`. Never set `spring.activemq.packages.trust-all=true`. Better still, don't use `ObjectMessage`: JSON also works for consumers that aren't written in Java.

JSON has a smaller version of the same problem. When the converter receives a type id it doesn't know, it treats the id as a class name and loads that class. So `JmsEventConverterConfig` calls `converter.setTrustedPackages()` with an empty list, which means that only the three mapped ids are accepted. A message with any other id fails, and on a queue it ends up in a [dead-letter queue](#redelivery-and-dead-letter-queues).

### <span style="color:hsl(150,80%,50%)">The contracts</span>

The formats are described in OpenAPI 3.1, one file per module:

- [`activemq-events.yaml`](activemq-common/src/main/resources/openapi/activemq-events.yaml) describes the three events.
- [`activemq-publisher-api.yaml`](activemq-publisher/src/main/resources/openapi/activemq-publisher-api.yaml) describes the REST API. The build generates `OrderRequest` and `BulkPublishResponse`, with their validation rules, from this file, so you won't find those classes in the source tree.

<a id="virtual-topics"></a>
## <span style="color:hsl(255,80%,58%)">6. 🪄 <a name="h-06-virtual-topics-broadcast-and-share-the-work"><img src="images/icons/heading/README/06-virtual-topics-broadcast-and-share-the-work.svg" height="36" align="middle" alt="Virtual topics: broadcast and share the work"></a></span>

Suppose billing and shipping both need every order, and each runs three instances to keep up. A topic would give each instance every order, so the work is done three times. A queue would give an order to billing *or* shipping. Neither fits.

A **virtual topic** combines them. You publish once to a topic, and the broker copies the message into one queue per group of consumers. Inside a group, the consumers share the work of their queue.

```mermaid
flowchart LR
    p[Publisher] -->|"1 message"| vt((VirtualTopic.orders))
    vt -->|copy| qa[["Consumer.billing.<br/>VirtualTopic.orders"]]
    vt -->|copy| qb[["Consumer.shipping.<br/>VirtualTopic.orders"]]
    qa --> a1[billing 1]
    qa --> a2[billing 2]
    qb --> b1[shipping 1]
    qb --> b2[shipping 2]
```

The names do all the work, so the broker needs no configuration:

- the topic is called `VirtualTopic.<name>`;
- each group listens on a queue called `Consumer.<group>.VirtualTopic.<name>`.

If you know Kafka, a group is a consumer group: every group gets all messages, and the members of a group divide them.

**In this project** there is one group, `workers`. Both `workerA` and `workerB` listen on `Consumer.workers.VirtualTopic.orders`, with three consumers each, so six consumers compete for every order. To see two groups instead, give each listener its own queue name under `app.queues` in the consumer's `application.yml`.

`VirtualTopic.orders` is also still an ordinary topic. That's how the plain and the durable subscriber each get every order too.

Three things to know about group queues:

- A group gets only what is published after its queue exists. The first consumer that connects creates it.
- Each group has its own copy. If billing fails on a message, shipping doesn't notice.
- A group queue stays when its consumers leave, and keeps filling up. Delete the queues of retired groups in the console. This project used to have a queue for each worker, and an old broker volume still held 43 messages in each of them.

<a id="prefetch-concurrency-and-order"></a>
## <span style="color:hsl(158,80%,58%)">7. ⚡ <a name="h-07-prefetch-concurrency-and-message-order"><img src="images/icons/heading/README/07-prefetch-concurrency-and-message-order.svg" height="36" align="middle" alt="Prefetch, concurrency and message order"></a></span>

ActiveMQ pushes messages to consumers instead of waiting to be asked. To avoid a pause after every message, it sends several ahead, and the consumer keeps them in memory. How many may be on their way is the **prefetch** limit: by default 1000 for a queue, 100 for a durable subscription and 32,767 for a plain topic subscriber.

```mermaid
sequenceDiagram
    participant B as Broker
    participant C as Consumer (prefetch 3)
    B->>C: m1, m2, m3
    Note over C: works on m1, m2 and m3 wait in memory
    C->>B: ack m1
    B->>C: m4
    C->>B: ack m2
    B->>C: m5
```

A large prefetch is fast. The price is that a waiting message is reserved for its consumer, even if another one is idle. For slow tasks use a prefetch of 1, set in the broker URL: `tcp://localhost:61616?jms.prefetchPolicy.queuePrefetch=1`.

### <span style="color:hsl(33,80%,58%)">Several consumers on one queue</span>

You scale a queue by adding consumers. In Spring that is the `concurrency` of a listener. Here it is `3-3` for each worker, meaning at least 3 and at most 3. The broker deals the messages out in turn (**round-robin**), and a consumer whose prefetch is full is skipped until it catches up.

Publish 20 orders and you can see it in the log. In a test run on ActiveMQ 6.3.2, one worker thread handled seq 4, 10 and 16: with six consumers, each gets every sixth message.

```bash
curl -X POST 'http://localhost:8080/v1/events/orders/bulk?count=20' \
  -H "Content-Type: application/json" \
  -d '{"product": "Widget", "quantity": 1, "amount": 9.99}'
```

### <span style="color:hsl(275,80%,58%)">What happens to the order?</span>

A queue hands out messages in the order they arrived. With one consumer, they are also processed in that order. With several, a later message can easily finish before an earlier one.

If order matters, there are two solutions:

- **Message groups** keep order where it is needed and still share the work. The producer sets the property `JMSXGroupID`, for example to the customer number. All messages with the same value go to the same consumer, one after the other. This is what a key does in Kafka.
- **An exclusive consumer** keeps order for the whole queue. Several consumers connect, but the broker gives everything to one of them, and another takes over when it leaves. You ask for it in the destination name: `my.queue?consumer.exclusive=true`.

The workers here need neither, because the orders have nothing to do with each other.

---

<a id="acknowledgement-and-transactions"></a>
## <span style="color:hsl(295,80%,58%)">8. ✅ <a name="h-08-acknowledgement-and-transactions"><img src="images/icons/heading/README/08-acknowledgement-and-transactions.svg" height="36" align="middle" alt="Acknowledgement and transactions"></a></span>

The broker keeps a message until the consumer confirms it with an **acknowledgement**. When that happens decides what a crash costs you. Acknowledge before the work and a crash loses the message. Acknowledge after the work and a crash repeats it.

JMS offers four modes. This is what they mean for a [`@JmsListener`][JmsListener] in Spring's default listener container ([`DefaultMessageListenerContainer`][DefaultMessageListenerContainer]):

| Mode                    | When the message is acknowledged        | If the listener throws                       |
|-------------------------|-----------------------------------------|----------------------------------------------|
| **Transacted session**  | The session commits after the listener returns | Rolled back and delivered again       |
| `CLIENT_ACKNOWLEDGE`    | By the container, after the listener returns   | Delivered again                       |
| `AUTO_ACKNOWLEDGE`      | *Before* the listener runs              | **Lost**                                     |
| `DUPS_OK_ACKNOWLEDGE`   | Some time later, in batches             | Usually lost, and a crash can cause duplicates |

`AUTO_ACKNOWLEDGE` surprises people. In plain JMS, where the broker calls your `MessageListener`, a message is acknowledged after your method returns. Spring's container fetches the message itself and calls you afterwards, and by then it is already acknowledged.

This project uses a **transacted session**, which is what Spring Boot chooses when you configure nothing: [`DefaultJmsListenerContainerFactoryConfigurer`][DefaultJmsListenerContainerFactoryConfigurer] turns it on unless you set `spring.jms.listener.session.transacted` or have a JTA transaction manager. If the listener returns, the session commits. If it throws, the session rolls back.

The transaction covers everything done through that session. The quote responder's reply is sent through it, so request and reply succeed or fail together. It does *not* cover a database or a REST call, and that gap is the source of most [duplicates](#duplicate-messages).

<a id="redelivery-and-dead-letter-queues"></a>
## <span style="color:hsl(85,80%,58%)">9. ☠️ <a name="h-09-redelivery-and-dead-letter-queues"><img src="images/icons/heading/README/09-redelivery-and-dead-letter-queues.svg" height="36" align="middle" alt="Redelivery and dead-letter queues"></a></span>

After a rollback the message is delivered again. That helps when the cause was temporary, such as a database that was restarting. It doesn't help when the message itself is the problem, for example because its JSON is broken. Such a **poison message** would fail forever, so after a few attempts it is moved to a **dead-letter queue** (DLQ), where a person can look at it.

```mermaid
flowchart LR
    q[["Consumer.workers.<br/>VirtualTopic.orders"]] --> l[worker]
    l -->|"returns"| ok["commit: message is gone"]
    l -->|"throws"| rb["rollback"]
    rb -->|"attempts 1 to 3:<br/>wait 0.5s, 1s, 2s"| l
    rb -->|"attempt 4"| dlq[["DLQ.Consumer.workers.<br/>VirtualTopic.orders"]]
```

Two sides share this job, and each has its own configuration:

- **The client decides when to give up.** Its [`RedeliveryPolicy`][RedeliveryPolicy] defaults to 6 redeliveries, 1 second apart. `RedeliveryConfig` sets 3 redeliveries, after 0.5, 1 and 2 seconds.
- **The broker decides where the message goes.** By default all failures end up in one shared queue, `ActiveMQ.DLQ`. `broker/activemq.xml` gives every queue its own, called `DLQ.<queue>`, so you can see where a message came from.

The waiting happens inside the consumer, and it stops that consumer completely. Messages it has already prefetched wait too. In the test run from section 7, seq 10 failed four times over 3.5 seconds, and seq 16, prefetched by the same consumer, was only handled after that. The other five consumers carried on. The advantage is that a consumer never overtakes its own messages. If order doesn't matter to you, `setNonBlockingRedelivery(true)` on the connection factory removes the wait.

To see it, start the consumer so that every tenth order fails:

```bash
mvn -pl activemq-consumer spring-boot:run -Dspring-boot.run.arguments=--app.listener.fail-seq-multiple=10

curl -X POST 'http://localhost:8080/v1/events/orders/bulk?count=20' \
  -H "Content-Type: application/json" -d '{"product": "Widget", "quantity": 1, "amount": 9.99}'
```

Orders 10 and 20 each fail four times and then appear in `DLQ.Consumer.workers.VirtualTopic.orders`. The other 18 are processed normally.

More about dead letters:

- A DLQ is an ordinary queue. You can browse it in the console, move messages back after fixing the cause, or listen on it. **Nothing empties it for you**, so watch its size.
- The broker adds a property `dlqDeliveryFailureCause` with the last exception.
- The per-queue rule covers queues only. When the *durable* topic subscriber gives up on a message, it goes to the shared `ActiveMQ.DLQ`. When a *plain* topic subscriber gives up, the message is dropped, because the broker never kept it for that subscriber.
- Messages that expire before anyone reads them are dead-lettered too.
- A redelivered message has `JMSRedelivered=true`, and `JMSXDeliveryCount` says which attempt this is.

<a id="duplicate-messages"></a>
## <span style="color:hsl(40,80%,58%)">10. 👯 <a name="h-10-duplicate-messages"><img src="images/icons/heading/README/10-duplicate-messages.svg" height="36" align="middle" alt="Duplicate messages"></a></span>

With acknowledgement after the work, no message is lost, but some arrive twice. This is called **at-least-once** delivery. The typical case is a consumer that finishes its work and dies before it can say so:

```mermaid
sequenceDiagram
    participant B as Broker
    participant C as Consumer
    participant D as Database
    B->>C: order 42
    C->>D: save order 42
    D-->>C: saved
    Note over C: crashes before the JMS commit
    Note over B: no acknowledgement, so order 42 is still here
    B->>C: order 42 again (JMSRedelivered = true)
    C->>D: save order 42 a second time?
```

A failure *after* a side effect does the same: if the listener saves the order and then throws, the redelivery saves it again.

No setting removes this gap, because the broker and the database commit separately. So the consumer has to be **idempotent**: handling a message twice must have the same result as handling it once. The usual way is to save the message's id in the same database transaction as the work:

```sql
-- 0 rows inserted: this message was handled before, so skip the work
INSERT INTO processed_message (message_id) VALUES (?) ON CONFLICT DO NOTHING;
```

Which id you choose matters. `JMSMessageID` stays the same when the broker *redelivers* a message. It is different when the *producer sends it again*, for instance because it never saw the reply to its first attempt. An id that belongs to the business event, such as an order number chosen by the caller, catches both.

**In this project** the order listeners only write to the log, so a duplicate does no harm and nothing filters them. Note that the publisher creates a new `orderId` for every order it publishes. A REST client that repeats a request therefore creates new orders, which no consumer could recognise as duplicates.

<a id="durable-subscriptions"></a>
## <span style="color:hsl(170,80%,58%)">11. 📌 <a name="h-11-durable-subscriptions"><img src="images/icons/heading/README/11-durable-subscriptions.svg" height="36" align="middle" alt="Durable subscriptions"></a></span>

A plain topic subscriber misses everything published while it is away. With a **durable subscription** the broker remembers the subscriber and keeps its messages until it comes back.

```mermaid
sequenceDiagram
    participant P as Publisher
    participant B as Broker
    participant D as DurableOrderListener
    D->>B: subscribe as activemq-consumer / orders-durable-sub
    D--xB: consumer stops
    P->>B: 5 orders
    Note over B: kept for this subscription
    D->>B: consumer starts with the same two names
    B->>D: the 5 orders
```

The broker recognises a subscription by two names together: the **client id** of the connection and the **subscription name**. Come back with the same pair and you continue where you left off. Change one of them and you are a new subscriber, while the old subscription keeps collecting messages that nobody reads.

Try it: stop the consumer, publish 5 orders, and start it again. `DurableOrderListener` logs all 5. The plain listener, `OrderCreatedEventListeners`, logs none of them.

A durable subscription allows only one connected consumer, so it can't share work. JMS 2.0 added *shared* durable subscriptions for this, but ActiveMQ Classic's client doesn't support them (6.2.10, as of 2026). Use a [virtual topic](#virtual-topics): its queues also keep messages for consumers that are away, and any number of consumers can read them.

<a id="persistence"></a>
## <span style="color:hsl(308,80%,58%)">12. 💾 <a name="h-12-persistence-surviving-a-broker-restart"><img src="images/icons/heading/README/12-persistence-surviving-a-broker-restart.svg" height="36" align="middle" alt="Persistence: surviving a broker restart"></a></span>

Messages waiting for a consumer must also survive a restart of the broker. That takes two things:

- **The producer marks the message as persistent.** The broker then writes it to disk before it confirms the send. This is the JMS default, and `QueueJmsConfig` states it explicitly. A non-persistent message is faster, but it is gone when the broker stops.
- **The broker keeps its files.** They are in the Docker volume `activemq-data`.

The files belong to **KahaDB**, ActiveMQ's message store. It has two parts: a journal, to which every message is appended, and an index that knows where each message is and which are still needed.

```mermaid
flowchart LR
    p[producer] -->|"1. persistent send"| b[broker]
    b -->|"2. append"| j[("journal<br/>db-1.log, db-2.log, ...")]
    b -->|"3. confirm"| p
    b -->|"4. deliver"| c[consumer]
    c -->|"5. acknowledge"| b
```

Appending to one file is much faster than updating many places on a disk. The price is paid when cleaning up: a journal file (32 MB by default) can only be deleted as a whole, once no message in it is needed. One forgotten message in a dead-letter queue keeps its entire file alive, which is a common reason for a disk that fills up mysteriously.

To try it, stop the consumer, publish 5 orders, run `docker restart activemq` and start the consumer. The workers and the durable subscriber receive all 5. The plain subscriber doesn't, because persistence only helps messages that are being kept for somebody.

---

<a id="request-reply"></a>
## <span style="color:hsl(33,80%,58%)">13. 🤝 <a name="h-13-request-reply"><img src="images/icons/heading/README/13-request-reply.svg" height="36" align="middle" alt="Request-reply"></a></span>

Sometimes the sender needs an answer. `POST /v1/orders/quote` asks the consumer to price an order and waits. The rule in this demo is that the total is quantity × unit price, and it is approved up to 5000.

```mermaid
sequenceDiagram
    participant C as REST client
    participant P as QuoteService
    participant Q as orders.quote.queue
    participant R as QuoteRequestListener
    participant T as temporary queue
    C->>P: POST /v1/orders/quote
    P->>Q: request (JMSReplyTo = temporary queue)
    Q->>R: request
    R->>T: reply (same JMSCorrelationID)
    T->>P: reply
    P-->>C: 200 {approved, totalPrice, note}
```

- **The publisher** calls `queueJmsTemplate.sendAndReceive(...)`. Spring creates a temporary queue, puts its name in the `JMSReplyTo` header, sends the request and waits up to 5 seconds. Without a reply the client gets a `504`.
- **The consumer** simply returns an `OrderQuoteReply` from its listener method. Spring sends it to the `JMSReplyTo` address and copies the `JMSCorrelationID`, so you can match request and reply in the logs.

```bash
curl -X POST http://localhost:8080/v1/orders/quote \
  -H "Content-Type: application/json" \
  -d '{"product": "Laptop", "quantity": 2, "amount": 1200.00}'
# {"approved":true,"totalPrice":2400.00,"note":"within approval limit"}
```

After those 5 seconds nobody is waiting any more, and the temporary queue is gone. So the request also **expires** after 5 seconds (`QueueJmsConfig.REQUEST_TIMEOUT_MS` sets both). Without that, a consumer that starts an hour later would still calculate the price, fail to deliver the reply, and try again until the request is dead-lettered. Now the broker moves the expired request to `DLQ.orders.quote.queue`, and no consumer ever sees it.

Keep in mind that this gives up a main advantage of messaging: the caller waits, and it fails when the consumer is down. If you need an immediate answer, a plain HTTP call is often simpler.

<a id="selectors"></a>
## <span style="color:hsl(340,80%,58%)">14. 🎯 <a name="h-14-selectors"><img src="images/icons/heading/README/14-selectors.svg" height="36" align="middle" alt="Selectors"></a></span>

A **selector** lets a consumer ask for only some of the messages. It is a condition in SQL style on headers and properties. It can't look into the body, which is one more reason to put such values in properties.

```java
@JmsListener(destination = "${app.topics.virtual-orders}", selector = "eventType = 'order-created'")
```

On a topic this is safe. On a queue, a message that matches nobody's selector stays there forever, so make sure that every message has a consumer that wants it.

<a id="delayed-delivery"></a>
## <span style="color:hsl(178,80%,58%)">15. ⏰ <a name="h-15-delayed-delivery"><img src="images/icons/heading/README/15-delayed-delivery.svg" height="36" align="middle" alt="Delayed delivery"></a></span>

The broker can hold a message and deliver it later, for example to send a reminder tomorrow or to retry in ten minutes. The producer sets a property:

| Property                                          | Meaning                                         |
|---------------------------------------------------|-------------------------------------------------|
| `AMQ_SCHEDULED_DELAY`                             | Deliver after this many milliseconds            |
| `AMQ_SCHEDULED_PERIOD` and `AMQ_SCHEDULED_REPEAT` | Deliver again at this interval, this many times |
| `AMQ_SCHEDULED_CRON`                              | Deliver at the times of a cron expression       |

It works only if the broker has `schedulerSupport="true"` on the `<broker>` element, which this project doesn't set. The standard JMS way, `setDeliveryDelay()`, isn't supported by ActiveMQ Classic's client (6.2.10, as of 2026).

---

<a id="how-spring-connects-the-pieces"></a>
## <span style="color:hsl(230,80%,58%)">16. 🌱 <a name="h-16-how-spring-connects-the-pieces"><img src="images/icons/heading/README/16-how-spring-connects-the-pieces.svg" height="36" align="middle" alt="How Spring connects the pieces"></a></span>

`spring-boot-starter-activemq` creates most of the beans. The project adds only what the defaults don't cover.

```mermaid
flowchart LR
    subgraph publisher["Publisher"]
        svc[EventPublisherService] --> jt[JmsTemplate]
        qs[QuoteService] --> qjt[queueJmsTemplate]
    end
    subgraph consumer["Consumer"]
        lc["Listener containers"] --> ann["@JmsListener methods"]
    end
    jt --> broker((ActiveMQ))
    qjt --> broker
    broker --> lc
```

- **[`ConnectionFactory`][ConnectionFactory]** opens connections, using the `spring.activemq.*` settings. Boot wraps it in a [`CachingConnectionFactory`][CachingConnectionFactory], so sending doesn't open a new connection each time.
- **[`JmsTemplate`][JmsTemplate]** sends. The publisher has two: the main one sends to topics, and `queueJmsTemplate` to the quote queue.
- **[`MessageConverter`][MessageConverter]** translates between objects and messages, as described in [section 5](#what-is-in-a-message).
- **A listener container** runs behind every [`@JmsListener`][JmsListener]. It holds the connection, fetches messages, calls your method, and commits or rolls back. The annotation's `containerFactory` says which factory builds it.

The consumer uses three container factories:

| Factory                       | Listens to                    | Used by                                      |
|-------------------------------|-------------------------------|----------------------------------------------|
| Boot's default                | topics                        | `OrderCreatedEventListeners`                 |
| `queueListenerFactory`        | queues                        | `OrderWorkerListeners`, `QuoteRequestListener` |
| `durableTopicListenerFactory` | topics, durable subscription  | `DurableOrderListener`                       |

Both of our own factories unwrap the `CachingConnectionFactory` first, as Boot does for its default one. A container keeps its connection open by itself, so a cache below it adds nothing. For the durable subscription it would even be wrong: the client id must be set before a connection starts, and the caching factory hands out one connection that everybody shares.

One trap is worth knowing. As soon as you define a `JmsTemplate` bean yourself, Boot no longer creates its own. That's why `QueueJmsConfig` defines both templates, although only the queue one is special.

<a id="inside-the-broker"></a>
## <span style="color:hsl(328,80%,58%)">17. 🏛️ <a name="h-17-inside-the-broker"><img src="images/icons/heading/README/17-inside-the-broker.svg" height="36" align="middle" alt="Inside the broker"></a></span>

The broker is a Java process. Clients reach it through **transport connectors**, one per protocol. Java clients use ActiveMQ's own protocol, OpenWire, on port 61616. AMQP, STOMP, MQTT and WebSocket exist for other languages, but `broker/activemq.xml` leaves them switched off, as the default configuration does.

### <span style="color:hsl(315,80%,58%)">What happens when it fills up?</span>

The broker limits what it uses, under `<systemUsage>` in `broker/activemq.xml`:

| Limit         | Protects                                  | Here            |
|---------------|-------------------------------------------|-----------------|
| `memoryUsage` | heap memory for messages                  | 70% of the heap |
| `storeUsage`  | disk space for KahaDB                     | 100 GB          |
| `tempUsage`   | disk space for non-persistent messages that don't fit in memory | 50 GB |

You can also limit the memory of a single destination. When a limit is reached, the broker by default slows the producers down: their `send()` blocks until there is room. This is called **producer flow control**. It protects the broker, but it can look strange from outside, because a REST call in the publisher hangs when the real problem is a consumer that stopped. So when producers freeze, check the consumers and the limits first.

### <span style="color:hsl(93,80%,58%)">More than one broker</span>

**For availability,** two brokers share one KahaDB directory. The first to lock it is active, and the other waits for the lock. Clients list both addresses, `failover:(tcp://b1:61616,tcp://b2:61616)`, and reconnect by themselves.

```mermaid
flowchart LR
    client["client"] --> m["broker 1<br/>active, holds the lock"]
    client -.->|"after a failover"| s["broker 2<br/>waits for the lock"]
    m --> disk[("shared KahaDB")]
    s -.-> disk
```

**For scale or distance,** brokers can be connected into a *network of brokers*. A broker passes messages on to another only when that one has consumers for them.

<a id="running-and-watching-the-broker"></a>
## <span style="color:hsl(223,80%,58%)">18. 🖥️ <a name="h-18-running-and-watching-the-broker"><img src="images/icons/heading/README/18-running-and-watching-the-broker.svg" height="36" align="middle" alt="Running and watching the broker"></a></span>

`docker compose up -d` starts `apache/activemq:6.3.2` with the project's own configuration:

| What                         | Where                                                               |
|------------------------------|---------------------------------------------------------------------|
| Address for JMS clients      | `tcp://localhost:61616`, user `admin`, password `admin`             |
| Web console                  | <http://localhost:8161/admin/>, same login                          |
| Dead-letter rule and login   | `broker/activemq.xml`                                               |
| Who may open the console     | `broker/jetty-security.xml`                                         |

Both applications read `ACTIVEMQ_BROKER_URL`, `ACTIVEMQ_USER` and `ACTIVEMQ_PASSWORD` from the environment, with the values above as defaults. Destination names, the workers' concurrency and the failure switch are under `app.*` in each `application.yml`.

Some lines in the Docker setup look odd until you know the reason:

- **The login is declared in `activemq.xml`.** The image normally adds it to that file at startup, but it can't change a file that is mounted from outside.
- **A second container, `activemq-data-owner`, runs first and stops again.** The 6.3 image runs as a normal user, while older images ran as root. A volume from an older image would be unreadable, and the broker would wait for its lock forever.
- **The process id file is in `/tmp`, which is emptied at every start.** The image keeps it in the data volume. After `docker restart` the start script then often mistook one of its own processes for a broker that was already running, and gave up.
- **The console accepts private network addresses.** By default it accepts only `127.0.0.1`, but requests through Docker's port mapping come from Docker's own network and got a `403`. The ports are published on `127.0.0.1` only, so other machines still can't connect.

### <span style="color:hsl(8,80%,58%)">What to watch</span>

The console shows queues, topics, durable subscribers and connections. In a queue you can read, move and delete the waiting messages:

![A queue opened in the ActiveMQ web console](images/messaging-broker-gui.png)

The same numbers are available for monitoring tools through JMX, Java's management interface:

| Number                           | Look closer when                                         |
|----------------------------------|----------------------------------------------------------|
| `QueueSize`                      | it keeps growing: consumers are too slow or gone         |
| `QueueSize` of a `DLQ.*` queue   | it is not 0                                              |
| `ConsumerCount`                  | it is 0 on a queue that should have consumers            |
| `ExpiredCount`                   | it rises: messages time out before anyone reads them     |
| `MemoryPercentUsage`             | it is close to 100: producers are about to be slowed down |

The broker also reports events such as a new connection or a slow consumer as messages, on topics that start with `ActiveMQ.Advisory.`. You can subscribe to them like any other topic.

The two applications have Actuator endpoints: `/actuator/health`, which includes the broker connection, `/actuator/metrics` and `/actuator/prometheus`.

<a id="activemq-kafka-or-rabbitmq"></a>
## <span style="color:hsl(145,80%,58%)">19. ⚖️ <a name="h-19-activemq-kafka-or-rabbitmq"><img src="images/icons/heading/README/19-activemq-kafka-or-rabbitmq.svg" height="36" align="middle" alt="ActiveMQ, Kafka or RabbitMQ?"></a></span>

|                        | ActiveMQ Classic                             | Kafka                                                | RabbitMQ                                |
|------------------------|----------------------------------------------|------------------------------------------------------|-----------------------------------------|
| Basic idea             | JMS broker with queues and topics            | A log that consumers read at their own position      | Exchanges route messages to queues      |
| After consumption      | Deleted                                      | Kept for a configured time                           | Deleted                                 |
| Read old messages again | No                                          | Yes                                                  | Only with streams                       |
| Broadcast and share    | Virtual topics                               | Consumer groups                                      | An exchange bound to several queues     |
| Order                  | Per queue, or per message group              | Per partition                                        | Per queue                               |
| Delayed messages       | Built in                                     | Not built in                                         | With a plugin or a trick with expiry    |
| Throughput             | Lowest of the three                          | Highest                                              | In between                              |
| A good choice for      | Java applications that use JMS, task queues, request-reply | Event streams, replay, very high volume | Flexible routing, many languages        |

The deepest difference is the second row. For ActiveMQ and RabbitMQ a message is a task that is done once it is acknowledged. For Kafka it is a fact that stays in the log for anyone to read later. The virtual topic in this project comes close to a Kafka topic with consumer groups, but without the replay.

![Kafka, ActiveMQ and RabbitMQ side by side](images/messaging-broker-types.png)

(The picture shows Kafka with ZooKeeper. Kafka 4 no longer uses it.)

<a id="experiments-to-try"></a>
## <span style="color:hsl(283,80%,58%)">20. 🧪 <a name="h-20-experiments-to-try"><img src="images/icons/heading/README/20-experiments-to-try.svg" height="36" align="middle" alt="Experiments to try"></a></span>

1. Stop the consumer, publish a burst, and look at the console: the worker queue holds the messages, and the topic doesn't ([section 4](#queues-and-topics)).
2. Give `workerA` and `workerB` separate queues and publish 10 orders. Each now gets all 10 ([section 6](#virtual-topics)).
3. Add `?consumer.exclusive=true` to the worker queue names and watch one thread do everything ([section 7](#prefetch-concurrency-and-order)).
4. Pass the product to `EventHeaderPostProcessor`, set it as `JMSXGroupID` there, and publish bursts of different products. Each product stays with one consumer ([section 7](#prefetch-concurrency-and-order)).
5. Let every tenth order fail and find it in the dead-letter queue ([section 9](#redelivery-and-dead-letter-queues)).
6. Set `schedulerSupport="true"` on the broker and `AMQ_SCHEDULED_DELAY` on an event, and watch it arrive late ([section 15](#delayed-delivery)).

<!-- Library classes mentioned above, linked to their source at the versions this project builds with. -->

[CachingConnectionFactory]: https://github.com/spring-projects/spring-framework/blob/v7.0.10/spring-jms/src/main/java/org/springframework/jms/connection/CachingConnectionFactory.java
[ConnectionFactory]: https://github.com/jakartaee/messaging/blob/3.1.0-RELEASE/api/src/main/java/jakarta/jms/ConnectionFactory.java
[DefaultJmsListenerContainerFactoryConfigurer]: https://github.com/spring-projects/spring-boot/blob/v4.1.2/module/spring-boot-jms/src/main/java/org/springframework/boot/jms/autoconfigure/DefaultJmsListenerContainerFactoryConfigurer.java
[DefaultMessageListenerContainer]: https://github.com/spring-projects/spring-framework/blob/v7.0.10/spring-jms/src/main/java/org/springframework/jms/listener/DefaultMessageListenerContainer.java
[Header]: https://github.com/spring-projects/spring-framework/blob/v7.0.10/spring-messaging/src/main/java/org/springframework/messaging/handler/annotation/Header.java
[JacksonJsonMessageConverter]: https://github.com/spring-projects/spring-framework/blob/v7.0.10/spring-jms/src/main/java/org/springframework/jms/support/converter/JacksonJsonMessageConverter.java
[JmsListener]: https://github.com/spring-projects/spring-framework/blob/v7.0.10/spring-jms/src/main/java/org/springframework/jms/annotation/JmsListener.java
[JmsTemplate]: https://github.com/spring-projects/spring-framework/blob/v7.0.10/spring-jms/src/main/java/org/springframework/jms/core/JmsTemplate.java
[MessageConverter]: https://github.com/spring-projects/spring-framework/blob/v7.0.10/spring-jms/src/main/java/org/springframework/jms/support/converter/MessageConverter.java
[MessagePostProcessor]: https://github.com/spring-projects/spring-framework/blob/v7.0.10/spring-jms/src/main/java/org/springframework/jms/core/MessagePostProcessor.java
[RedeliveryPolicy]: https://github.com/apache/activemq/blob/activemq-6.2.10/activemq-client/src/main/java/org/apache/activemq/RedeliveryPolicy.java
