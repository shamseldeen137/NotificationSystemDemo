# 🤝 System Design & Microservices Interview Guide

This guide contains system design and .NET microservices interview questions focused on event-driven systems, transactional messaging, and transactional integrity. 

---

## 🟢 Junior-Level Questions

### Q1: What is the "Dual Write" problem in microservices, and how do we solve it?
- **The Core Concept**: The Dual Write problem occurs when an application updates two external resources (e.g., a local database and a message broker) sequentially. If the first write succeeds but the second fails (due to a crash or network dropout), the system is left in an inconsistent state.
- **In this Project**: The **[CreateOrderWithKafkaCommandHandler.cs](file:///D:/NotificationSystemDemo/src/Services/OrderService/Application/Orders/Commands/CreateOrderWithKafka/CreateOrderWithKafkaCommandHandler.cs)** contains this bug. It commits the order to SQL Server and then publishes directly to Kafka. If Kafka is down, the order is created, but no notification is sent. We solve it using the Outbox pattern in **[CreateOrderCommandHandler.cs](file:///D:/NotificationSystemDemo/src/Services/OrderService/Application/Orders/Commands/CreateOrder/CreateOrderCommandHandler.cs)**, where the order and the outbox message are saved together in one atomic transaction.
- **The Trade-off**: Solving it requires extra storage (an Outbox table), background publishing workers, and latency overhead, but guarantees 100% data integrity.
- **The Trap**: Candidates often suggest wrapping the DB write and broker publish in a `try-catch` block. This does not protect against system crashes or process terminations that occur between the two writes.

---

### Q2: What is the difference between RabbitMQ and Kafka? When would you choose one over the other?
- **The Core Concept**: RabbitMQ is a queue-based broker designed for smart routing of commands/tasks to consumers, where messages are deleted once processed. Kafka is a distributed append-only log where consumers pull data and retain offsets, allowing message replays.
- **In this Project**:
  - We use **RabbitMQ** for the Manual Outbox path (**[RabbitMqNotificationsConsumerBackgroundService.cs](file:///D:/NotificationSystemDemo/src/Services/NotificationService/Application/BackgroundServices/RabbitMqNotificationsConsumerBackgroundService.cs)**) and CAP.
  - We use **Kafka** for the CDC path (**[OrdersCdcConsumerBackgroundService.cs](file:///D:/NotificationSystemDemo/src/Services/OrderService/Application/BackgroundServices/OrdersCdcConsumerBackgroundService.cs)**) and direct publishing.
- **The Trade-off**:
  - **RabbitMQ**: Simpler queue management, flexible message routing, lower operational overhead. Poor scalability for high-throughput stream processing and lacks native replayability.
  - **Kafka**: Exceptional throughput (1M+ events/sec), native event replay, and scalable partition fanout. High operational complexity (requires Kafka Connect, ZooKeeper/KRaft, and partition management).
- **The Trap**: Claiming "Kafka is always better because it is faster." For complex routing (e.g., routing orders to different queues based on warehouse location), RabbitMQ exchanges are far more suitable and easier to configure than Kafka partitions.

---

## 🟡 Mid-Level Questions

### Q3: What is "Change Data Capture" (CDC), and how does it compare to the classic Outbox pattern?
- **The Core Concept**: CDC captures row-level database changes directly from the engine's transaction log (e.g., SQL Server LSN) and streams them to a message broker. The application remains unaware of the message broker on the writing path.
- **In this Project**: 
  - **Outbox Pattern**: App explicitly writes to an `OutboxMessages` table; a publisher background worker polls the table.
  - **CDC Path**: App writes *only* to the `Orders` table. The **[OrderDatabaseCdcInitializerBackgroundService.cs](file:///D:/NotificationSystemDemo/src/Services/OrderService/Application/BackgroundServices/OrderDatabaseCdcInitializerBackgroundService.cs)** enables CDC on SQL Server, and a Debezium connector streams the log events to Kafka.
- **The Trade-off**:
  - **Outbox**: Requires application-level boilerplates and introduces database polling load. However, it is database-agnostic and allows inserting arbitrary metadata (like HTTP headers).
  - **CDC**: Zero application overhead on the write path and avoids polling performance penalties. However, it requires running complex external components (Debezium + Kafka Connect) and locks the architecture to specific database features.
- **The Trap**: Thinking CDC is free. It creates CPU overhead on the database engine because it must parse transaction logs. It also generates data-bloat in system tables (`cdc.dbo_Orders_CT`).

---

### Q4: Why is idempotency critical in event-driven microservices, and how is it implemented?
- **The Core Concept**: In distributed systems, network drops can cause duplicate messages (due to retries). Idempotency ensures that processing a message multiple times has the same outcome as processing it once.
- **In this Project**: 
  - In **[RabbitMqNotificationsConsumerBackgroundService.cs](file:///D:/NotificationSystemDemo/src/Services/NotificationService/Application/BackgroundServices/RabbitMqNotificationsConsumerBackgroundService.cs)**, we parse the message header's `MessageId` and verify if it exists in the database using `ExistsBySourceEventIdAsync()`. If it exists, we skip it.
  - In **[OrdersCdcConsumerOptimizedBackgroundService.cs](file:///D:/NotificationSystemDemo/src/Services/OrderService/Application/BackgroundServices/OrdersCdcConsumerOptimizedBackgroundService.cs)**, we write message offsets (`{topic}_{partition}_{offset}`) to the `CdcMessageInbox` database table.
- **The Trade-off**: Idempotency checks require a database lookup (and write) for every single processed event, adding I/O overhead. The benefit is preventing duplicate actions (such as sending double notifications or charging a credit card twice).
- **The Trap**: Relying only on a memory cache (like an in-memory dictionary) for idempotency tracking. If the service crashes and restarts, the cache is lost, leading to duplicates. You must use a persistent store (relational DB or Redis with proper persistence configuration).

---

## 🔴 Senior-Level Questions

### Q5: How does DotNetCore.CAP enlist in local database transactions? How does this protect against Dual Writes?
- **The Core Concept**: CAP hooks into the database transaction context. When the publisher enlists inside an EF Core transaction, CAP intercepts the publish command and writes the message payload to its own internal table (e.g., `cap.published`) within the *same* database transaction.
- **In this Project**: In **[CreateOrderWithCapCommandHandler.cs](file:///D:/NotificationSystemDemo/src/Services/OrderService/Application/Orders/Commands/CreateOrderWithCap/CreateOrderWithCapCommandHandler.cs)**:
  ```csharp
  using var transaction = _dbContext.Database.BeginTransaction(_capPublisher, autoCommit: true);
  // ... Writes Order to Orders table ...
  await _capPublisher.PublishAsync(IntegrationEventTopics.CapOrderCreated, integrationEvent, headers, cancellationToken);
  await _dbContext.SaveChangesAsync(cancellationToken);
  ```
  CAP automatically injects its database commands into the active database transaction.
- **The Trade-off**:
  - **Pros**: Reduces boilerplate code compared to a manual outbox, manages background retries automatically, and provides a monitoring dashboard.
  - **Cons**: Intrusive (injects tables into your database schema) and couples the domain layer to the CAP framework.
- **The Trap**: Assuming `_capPublisher.PublishAsync` immediately sends the message to RabbitMQ. It does not; it only writes it to the database. The actual publish to RabbitMQ occurs asynchronously via a background worker thread.

---

### Q6: If you process events in parallel to increase throughput, how do you handle ordering?
- **The Core Concept**: In event-driven systems, order is critical (e.g., processing an order's `Created` event before its `Updated` event). By default, processing Kafka messages concurrently in the consumer application breaks ordering guarantees.
- **In this Project**: The **[OrdersCdcConsumerOptimizedBackgroundService.cs](file:///D:/NotificationSystemDemo/src/Services/OrderService/Application/BackgroundServices/OrdersCdcConsumerOptimizedBackgroundService.cs)** uses `CdcBatchProcessor` to run up to 10 concurrent processing tasks. If an update event is processed faster than its create event, it will fail or corrupt state.
- **The Trade-off**:
  - **Sequential Processing**: Guarantees perfect ordering but bottlenecks throughput to single-thread speeds (e.g., 50-100 msg/sec).
  - **Concurrent Processing**: Delivers massive throughput (1000+ msg/sec) but introduces out-of-order execution risk.
- **The Solution**: Use Kafka partitions. Ensure messages for the same aggregate (e.g., same `OrderId`) use the same partition key. Inside the consumer, use actor-based systems or thread-pinning where a dedicated single thread handles a specific queue of messages for that partition, ensuring aggregate-level sequential execution.
- **The Trap**: Believing that locking database rows solves the ordering issue. While it prevents concurrent updates, it does not guarantee that the events execute in the correct logical sequence.

---

## 👑 Staff / Architect-Level Questions

### Q7: Explain why SQL Server CDC breaks Distributed Tracing (Correlation ID) across services. How would you solve this?
- **The Core Concept**: Distributed Tracing relies on passing tracing headers (like `CorrelationId` or `W3C Traceparent`) from the HTTP web request through the broker to the consumer. In CDC, the event publisher is the SQL Server Engine itself, which reads from the database transaction log. Relational databases do not store the HTTP context of the transaction in the row data.
- **In this Project**: The `Order` entity (**[Order.cs](file:///D:/NotificationSystemDemo/src/Services/OrderService/Domain/Entities/Order.cs)**) has no `CorrelationId` column. When Debezium reads the database transaction logs, it only has access to the database row fields. As a result, the `CorrelationId` generated in **[CorrelationIdMiddleware.cs](file:///D:/NotificationSystemDemo/src/BuildingBlocks/Observability/CorrelationIdMiddleware.cs)** is lost.
- **The Trade-off**: Choosing CDC simplifies publishing code but makes end-to-end telemetry and request tracing impossible without schema workarounds.
- **The Solution**: 
  1. Add a `CorrelationId` column to the database tables (`Orders`).
  2. Map the current HTTP Correlation ID to the entity record during creation.
  3. When Debezium captures the row state change, the payload will include the `CorrelationId` column.
  4. Configure Debezium transformations (SMT) to extract the `CorrelationId` field and write it into the outgoing Kafka message headers, allowing the consumer to read it.
- **The Trap**: Thinking distributed tracing is only for debug logs. Without trace context propagation across database boundaries, tracing platforms (Jaeger, OpenTelemetry) cannot build complete request traces, causing parent and child spans to be orphaned.

---

### Q8: Analyze the CAP Theorem trade-offs when choosing between a polling Manual Outbox (AP) and a strict 2-Phase Commit (CP) architecture.
- **The Core Concept**: 
  - **Polling Outbox (AP)**: prioritizes Availability. If the network is partitioned, the local service can still write to its database and return a success status to the client immediately. The outbox publisher will retry publishing to the broker once the network restores. Consistency is eventual.
  - **2-Phase Commit (2PC) / CP**: prioritizes Consistency. It enlists both the database and the message broker in a distributed transaction (e.g., using MS DTC or WS-AtomicTransaction). If either resource is unreachable, the transaction fails.
- **In this Project**: All outbox and CDC implementations in this solution choose **AP** (eventual consistency).
- **The Trade-off**:
  - **2PC / CP**:
    - *Benefits*: Immediate consistency (no out-of-sync windows).
    - *Costs*: Severe latency amplification (coordinator overhead, multiple network round-trips) and vulnerable availability. If the broker is offline, the service cannot save orders!
  - **Outbox / AP**:
    - *Benefits*: High performance, decoupling, and high availability.
    - *Costs*: Complex downstream design to handle temporary inconsistency, duplicate message processing, and lag.
- **The Trap**: Believing 2PC guarantees consistency in cloud deployments. Under network splits (partitions), distributed transaction coordinators are prone to locking resources and blocking execution, which can degrade system-wide availability. AP with transactional outbox and idempotency is the standard pattern for web-scale architectures.
