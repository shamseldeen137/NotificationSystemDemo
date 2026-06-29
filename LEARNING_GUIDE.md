# 🎓 Learning Guide - Messaging & Transactional Patterns

This guide provides an educational breakdown of message brokers, transactional patterns (Outbox, CAP, CDC), Debezium configuration, operational cheat sheets, and deep-dive code reviews.

---

## 1. Core Messaging Systems: RabbitMQ vs. Kafka

A comparison of RabbitMQ (a message broker) and Apache Kafka (a distributed commit log):

```
       RabbitMQ: Queue-Based                      Apache Kafka: Log-Based
  ┌─────────────────────────────────┐        ┌─────────────────────────────────┐
  │         [Exchange]              │        │           [Topic]               │
  │          /      \               │        │  ┌───────────────┬───────────┐  │
  │    (Route)      (Route)         │        │  │ Partition 0   │ Offset 0  │  │
  │        /          \             │        │  │               ├───────────┤  │
  │  ┌────▼────┐    ┌──▼─────┐      │        │  │               │ Offset 1  │  │
  │  │ Queue A │    │ Queue B│      │        │  │               ├───────────┤  │
  │  │         │    │        │      │        │  │               │ Offset 2  │  │
  │  └────┬────┘    └───┬────┘      │        │  └───────────────┴───────────┘  │
  └───────┼─────────────┼───────────┘        │  ┌───────────────┬───────────┐  │
          ▼             ▼                    │  │ Partition 1   │ Offset 0  │  │
      Consumer A    Consumer B               │  │               ├───────────┤  │
                                             │  │               │ Offset 1  │  │
                                             │  └───────────────┴───────────┘  │
                                             └──────────┬─────────────┬────────┘
                                                        ▼             ▼
                                                   Consumer G1   Consumer G2
```

### RabbitMQ (Smart Broker, Dumb Consumer)
- **Architecture**: Employs Exchanges (Direct, Fanout, Topic, Headers) to route events into Queues based on routing keys.
- **Consumption Model**: Messages are pushed to consumers. Once a consumer acknowledges (`BasicAck`) a message, it is permanently deleted from the queue.
- **State Management**: The broker tracks who has read what and manages message states.
- **Best Use Case**: Task distribution, complex routing rules, commands, RPC workflows.

### Apache Kafka (Dumb Broker, Smart Consumer)
- **Architecture**: A distributed append-only record log structured into Partitions.
- **Consumption Model**: Consumers pull messages from partitions. Consuming a message does not delete it. Messages remain in the partition until a retention policy expires (e.g., 7 days).
- **State Management**: The consumer tracks its progress via an **Offset** (a pointer within the partition log).
- **Consumer Groups**: A group of consumers coordinate so that each partition is processed by exactly one member of the group. If a consumer crashes, partitions are reassigned (rebalanced).
- **Best Use Case**: High-throughput event streaming, event replay, real-time analytics.

---

## 2. Transactional Event Patterns & The CAP Theorem

### The Dual-Write Problem
When an application needs to update a database and publish an event to a broker, doing them in sequence creates a reliability hazard:
```
State A: DB Write succeeds ──► State B: Publisher Crashes! ──► (Broker event lost, services out-of-sync)
```
Even if wrapped in a try-catch, if the network drops or the server crashes between the two writes, the system is left in an inconsistent state.

### Transactional Outbox Pattern
Overcomes the Dual-Write issue by writing both the entity state and the event payload (as an Outbox record) to the same database. Because relational databases support atomic transactions, either both succeed or both fail:
1. Save `Order` and `OutboxMessage` in one database transaction.
2. A separate worker polls the Outbox table, publishes events, and marks them as `Processed`.

### Change Data Capture (CDC)
An alternative to polling outbox tables. The application simply writes to its business tables. A CDC engine (like Debezium) monitors the database's Transaction Log (SQL Server LSN, Postgres WAL) and automatically streams modifications to a broker. This eliminates polling overhead and app-level messaging logic.

### The CAP Theorem and Eventual Consistency
The CAP Theorem states that a distributed system can only provide two of three guarantees:
- **Consistency (C)**: Every read receives the most recent write or an error.
- **Availability (A)**: Every request receives a non-error response.
- **Partition Tolerance (P)**: The system continues to operate despite network partition/message drops.

In microservices, network partitions will happen, forcing us to choose between **Consistency** and **Availability**:
- **Manual Outbox / CAP / CDC Paths** choose **Availability (AP)**. When an order is created, the system immediately returns a success status (high availability) and updates other services asynchronously via brokers. The downstream services are **eventually consistent** (they will catch up once message transmission completes).

---

## 3. Debezium & Kafka Connect Deep Dive

**Debezium** uses Kafka Connect to capture row-level changes. For SQL Server, it reads the transaction log via SQL Server's CDC Agent, tracking **Log Sequence Numbers (LSNs)**.

### Debezium Message Format
A change event emitted by Debezium contains a `before` state, `after` state, and execution metadata. 

Example payload from the **`dbo.Orders`** table:
```json
{
  "before": null,
  "after": {
    "Id": "9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d",
    "CustomerName": "Jane Doe",
    "ProductName": "Ultimate Laptop",
    "Quantity": 2,
    "UnitPrice": 1500.00,
    "TotalAmount": 3000.00,
    "CreatedAtUtc": 1782638400000
  },
  "source": {
    "version": "2.5.4.Final",
    "connector": "sqlserver",
    "name": "notification-system-demo",
    "db": "NotificationSystemDemo.Orders",
    "schema": "dbo",
    "table": "Orders",
    "txId": "00000000000001bc"
  },
  "op": "c",
  "ts_ms": 1782638400500
}
```
- **`op` (Operation Type)**: 
  - `c`: Create (Insert)
  - `u`: Update
  - `d`: Delete
  - `r`: Read (Initial snapshot)
- **`ts_ms`**: Timestamp when the event was captured.

### Connector Configuration (`orders-cdc-connector.json`)
The configuration registers Debezium with Kafka Connect:
- **`database.hostname`** & **`database.port`**: Database coordinates.
- **`database.names`**: SQL Server databases to capture.
- **`table.include.list`**: Limits capture to the target tables (e.g., `dbo.Orders`).
- **`transforms`**: Debezium message flattening transforms (e.g., extracting the `after` block or custom routing headers) can be applied to map source data to clean broker payloads.

---

## 4. Operational Cheat Sheet (CLI Commands)

Commands for running and monitoring the system infrastructure locally:

### Docker Compose Profiles
```bash
# Start all infrastructure (SQL Server, Kafka, ZooKeeper, RabbitMQ, Kafka Connect, Kafka UI, Connect-Init)
docker-compose --profile scaffold up -d

# Stop and remove containers
docker-compose --profile scaffold down
```

### SQL Server CDC Status Queries
Verify CDC state in SQL Server (`sqlcmd`):
```sql
-- Check if CDC is enabled on the database
SELECT name, is_cdc_enabled 
FROM sys.databases 
WHERE name = 'NotificationSystemDemo.Orders';

-- List tables that have CDC enabled
SELECT s.name AS SchemaName, t.name AS TableName, ct.role_name
FROM sys.tables t
INNER JOIN sys.schemas s ON s.schema_id = t.schema_id
INNER JOIN cdc.change_tables ct ON ct.source_object_id = t.object_id;

-- Query the transaction log capture changes for Orders
SELECT * FROM cdc.dbo_Orders_CT;
```

### Kafka Connect & Debezium APIs
```bash
# List active connectors
curl -s http://localhost:8083/connectors

# Check status of the Orders CDC connector
curl -s http://localhost:8083/connectors/orders-table-cdc/status

# Pause the connector
curl -s -X PUT http://localhost:8083/connectors/orders-table-cdc/pause

# Resume the connector
curl -s -X PUT http://localhost:8083/connectors/orders-table-cdc/resume
```

### Kafka Topic Operations
```bash
# List all active Kafka topics
docker exec -it notificationsystemdemo-kafka kafka-topics.sh \
  --bootstrap-server localhost:9092 --list

# View details of the Orders CDC topic
docker exec -it notificationsystemdemo-kafka kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --topic notification-system-demo.orders.cdc.dbo.Orders --describe

# Consume messages from the CDC topic from the beginning
docker exec -it notificationsystemdemo-kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic notification-system-demo.orders.cdc.dbo.Orders \
  --from-beginning

# Inspect consumer group lags
docker exec -it notificationsystemdemo-kafka kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group notification-system-demo-orders-cdc-consumer --describe
```

---

## 5. Code Analysis & Architectural Criticisms

An inspection of the codebase highlights several design vulnerabilities:

### File: [OutboxPublisherBackgroundService.cs](file:///D:/NotificationSystemDemo/src/Services/OrderService/Application/BackgroundServices/OutboxPublisherBackgroundService.cs)
- **Problem (Line 63-77)**: High DB Polling overhead.
```csharp
using var timer = new PeriodicTimer(TimeSpan.FromSeconds(Math.Max(1, _publisherOptions.PollingIntervalSeconds)));
while (!stoppingToken.IsCancellationRequested)
{
    await PublishPendingMessagesAsync(channel, stoppingToken);
    await timer.WaitForNextTickAsync(stoppingToken);
}
```
- **Criticism**: Every second, it queries `SELECT TOP (BatchSize) ... FROM OutboxMessages`. In environments with low transaction volumes, 99.9% of these queries return 0 rows but consume database CPU and I/O.
- **Alternative**: Use CDC (which is push-based) or implement a database trigger / database notification pipeline (like PostgreSQL `LISTEN/NOTIFY` or SQL Server Query Notifications) to wake up the publisher.

### File: [OrdersCdcConsumerOptimizedBackgroundService.cs](file:///D:/NotificationSystemDemo/src/Services/OrderService/Application/BackgroundServices/OrdersCdcConsumerOptimizedBackgroundService.cs)
- **Problem (Line 186-190)**: Parallel processing of a Kafka batch breaks ordering.
```csharp
var result = await _batchProcessor.ProcessBatchAsync(
    batch,
    message => HandleCdcChangeAsync(message, options, stoppingToken),
    options.MaxConcurrentTasks,
    stoppingToken);
```
- **Criticism**: Calling `ProcessBatchAsync` with `MaxConcurrentTasks` (default: 10) uses `SemaphoreSlim` to process messages in parallel. Kafka guarantees partition-level message ordering. If an `UPDATE` event executes in parallel with a `CREATE` event for the same order, the update may execute first and fail (or worse, overwrite the newer state when the create finishes later).
- **Alternative**: Parallelize by hashing the `OrderId` so that events for a given order are routed to the same partition, and process each partition sequentially (single thread per partition).

### File: [CreateOrderWithKafkaCommandHandler.cs](file:///D:/NotificationSystemDemo/src/Services/OrderService/Application/Orders/Commands/CreateOrderWithKafka/CreateOrderWithKafkaCommandHandler.cs)
- **Problem (Line 35-38)**: The Dual-Write bug.
```csharp
await _orderRepository.AddAsync(order, cancellationToken);
await _orderRepository.SaveChangesAsync(cancellationToken);
await _producer.PublishOrderCreatedAsync(integrationEvent, order.Id, cancellationToken);
```
- **Criticism**: If the SQL Server database saves the order successfully, but the Kafka network link fails during `PublishOrderCreatedAsync`, the transaction is committed, but the notification service is never notified. This leaves the order orphaned without downstream notifications.
- **Alternative**: Use the Outbox Pattern or CAP publishing to ensure transactional integrity.
