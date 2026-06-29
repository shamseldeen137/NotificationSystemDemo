# 🏛️ Architecture Guide - NotificationSystemDemo

Welcome to the **Architecture Guide** for the `NotificationSystemDemo` solution. This document details the system design, explains the coexistence of four different messaging paths, visualizes the data flows, and reviews current code quality issues.

---

## 1. System Overview

`NotificationSystemDemo` is an educational, production-ready .NET 9 microservices solution showcasing Clean Architecture, CQRS, Entity Framework Core, SQL Server, and multiple message brokers (RabbitMQ and Kafka). 

The primary business flow is **Order Processing and Notification Delivery**:
- **[OrderService](file:///D:/NotificationSystemDemo/src/Services/OrderService)**: Exposes endpoints to create orders, persisting them to a SQL Server database (`NotificationSystemDemo.Orders`).
- **[NotificationService](file:///D:/NotificationSystemDemo/src/Services/NotificationService)**: Subscribes to order creation events, processing and storing notifications in its database (`NotificationSystemDemo.Notifications`).

To demonstrate different architectural approaches to transactional messaging, the solution integrates **four coexisting messaging paths** side-by-side.

---

## 2. Coexisting Messaging Paths

```mermaid
flowchart TD
    subgraph Client Requests
        Client[API Clients / Swagger]
    end

    subgraph OrderService [OrderService (Publisher)]
        direction TB
        OC[OrdersController] -->|EF Core Transaction| DB[(SQL Server)]
        OC -->|Path 1: Manual Outbox| OB[OutboxMessages Table]
        OC -->|Path 3: Direct Kafka| KProd[KafkaProducer]
        OC -->|Path 2: CAP| CAPPublished[cap.Published Table]
    end

    subgraph Broker Infra [Brokers & CDC Pipeline]
        OB -.->|Polling Worker| RMQ_Manual[RabbitMQ: orders-queue]
        CAPPublished -.->|CAP Publisher Worker| RMQ_Cap[RabbitMQ: cap.OrderCreated]
        KProd -.->|Direct Publish| Kafka_Direct[Kafka: order-created-direct]
        
        DB -.->|Transaction Log| SQL_CDC{SQL Server CDC Engine}
        SQL_CDC -.->|Internal Log Reader| CDC_Tables[cdc.dbo_Orders_CT]
        CDC_Tables -.->|Kafka Connect / Debezium| Kafka_CDC[Kafka: orders.cdc.dbo.Orders]
    end

    subgraph NotificationService [NotificationService (Subscriber)]
        direction TB
        RMQ_Manual -->|Path 1: RabbitMQ Consumer| RMQ_Manual_Handler[RabbitMQ Background Consumer]
        RMQ_Cap -->|Path 2: CAP Subscriber| CAP_Handler[CapOrderCreatedSubscriber]
        Kafka_Direct -->|Path 3: Kafka Direct Consumer| Kafka_Direct_Handler[Kafka Background Consumer]
        Kafka_CDC -->|Path 4: CDC Consumer| CDC_Handler[OrdersCdcConsumerBackgroundService]
        
        RMQ_Manual_Handler -->|Store Notification| NotifDB[(Notification DB)]
        CAP_Handler -->|Store Notification| NotifDB
        Kafka_Direct_Handler -->|Store Notification| NotifDB
        CDC_Handler -->|Store Notification| NotifDB
    end
    
    classDef path1 fill:#f9f,stroke:#333,stroke-width:2px;
    classDef path2 fill:#bbf,stroke:#333,stroke-width:2px;
    classDef path3 fill:#fbb,stroke:#333,stroke-width:2px;
    classDef path4 fill:#bfb,stroke:#333,stroke-width:2px;
    
    class OB,RMQ_Manual,RMQ_Manual_Handler path1;
    class CAPPublished,RMQ_Cap,CAP_Handler path2;
    class KProd,Kafka_Direct,Kafka_Direct_Handler path3;
    class SQL_CDC,CDC_Tables,Kafka_CDC,CDC_Handler path4;
```

---

### Path 1: Manual Transactional Outbox (RabbitMQ)
- **Concept**: Guarantees at-least-once delivery using a custom outbox database table.
- **Publisher Flow**: Inside a database transaction, `OrderService` inserts the `Order` record and a serialized event record into the `OutboxMessages` table via **[CreateOrderCommandHandler.cs](file:///D:/NotificationSystemDemo/src/Services/OrderService/Application/Orders/Commands/CreateOrder/CreateOrderCommandHandler.cs)**.
- **Dispatch**: A background task **[OutboxPublisherBackgroundService.cs](file:///D:/NotificationSystemDemo/src/Services/OrderService/Application/BackgroundServices/OutboxPublisherBackgroundService.cs)** polls the database for pending outbox messages, publishes them to RabbitMQ, and marks them as processed.
- **Subscriber Flow**: A background task **[RabbitMqNotificationsConsumerBackgroundService.cs](file:///D:/NotificationSystemDemo/src/Services/NotificationService/Application/BackgroundServices/RabbitMqNotificationsConsumerBackgroundService.cs)** consumes messages from RabbitMQ, checks for duplicate message IDs to guarantee idempotency, writes a `Notification` record to the database, and acknowledges the message.

### Path 2: CAP (DotNetCore.CAP) (RabbitMQ + SQL Server)
- **Concept**: A mature, convention-driven framework implementation of the Outbox pattern.
- **Publisher Flow**: Inside **[CreateOrderWithCapCommandHandler.cs](file:///D:/NotificationSystemDemo/src/Services/OrderService/Application/Orders/Commands/CreateOrderWithCap/CreateOrderWithCapCommandHandler.cs)**, EF Core enlists `ICapPublisher` in the local transaction using `BeginTransaction(capPublisher, autoCommit: true)`. CAP automatically creates internal schema tables (`cap.published` and `cap.received`) and inserts the message payload to `cap.published` atomically.
- **Dispatch**: CAP's background threads read from `cap.published` and publish events to RabbitMQ.
- **Subscriber Flow**: The **[CapOrderCreatedSubscriber.cs](file:///D:/NotificationSystemDemo/src/Services/NotificationService/Application/Consumers/CapOrderCreatedSubscriber.cs)** uses attributes (`[CapSubscribe]`) to process events. CAP automatically stores received messages in `cap.received` for idempotency and runs retry loops upon consumer failures.

### Path 3: Direct Kafka (No Transactional Protection)
- **Concept**: Direct, low-latency event publishing without database staging.
- **Publisher Flow**: Inside **[CreateOrderWithKafkaCommandHandler.cs](file:///D:/NotificationSystemDemo/src/Services/OrderService/Application/Orders/Commands/CreateOrderWithKafka/CreateOrderWithKafkaCommandHandler.cs)**, the order is saved to the database. Immediately after saving, **[KafkaOrderCreatedProducer.cs](file:///D:/NotificationSystemDemo/src/Services/OrderService/Application/Services/KafkaOrderCreatedProducer.cs)** publishes the `OrderCreatedIntegrationEvent` directly to the Kafka topic.
- **Subscriber Flow**: The **[KafkaNotificationsConsumerBackgroundService.cs](file:///D:/NotificationSystemDemo/src/Services/NotificationService/Application/BackgroundServices/KafkaNotificationsConsumerBackgroundService.cs)** polls the Kafka topic, writes the notification, and manually commits offsets.

### Path 4: Change Data Capture (CDC) with Debezium & Kafka Connect
- **Concept**: Captures modifications directly from the SQL Server Transaction Log, decoupling database persistence from event publishing.
- **Publisher Flow**: The application code only inserts records to the `Orders` table. The application database initializer **[OrderDatabaseCdcInitializerBackgroundService.cs](file:///D:/NotificationSystemDemo/src/Services/OrderService/Application/BackgroundServices/OrderDatabaseCdcInitializerBackgroundService.cs)** enables SQL Server CDC on the database.
- **CDC Daemon**: The SQL Server CDC engine extracts changes directly from the transaction log and writes them to a system table (`cdc.dbo_Orders_CT`).
- **Debezium/Kafka Connect**: A Docker-hosted Debezium connector (`orders-table-cdc`) polls the SQL Server CDC tables and streams database changes as structured JSON events to the Kafka topic `notification-system-demo.orders.cdc.dbo.Orders`.
- **Subscriber Flow**: **[OrdersCdcConsumerBackgroundService.cs](file:///D:/NotificationSystemDemo/src/Services/OrderService/Application/BackgroundServices/OrdersCdcConsumerBackgroundService.cs)** consumes database changes from Kafka and handles operations based on the operation type (`c` for create, `u` for update, `d` for delete). An optimized consumer **[OrdersCdcConsumerOptimizedBackgroundService.cs](file:///D:/NotificationSystemDemo/src/Services/OrderService/Application/BackgroundServices/OrdersCdcConsumerOptimizedBackgroundService.cs)** handles high traffic using concurrent batching, idempotency checking, and Dead Letter Queues (DLQ).

---

## 3. Technology Strategy & Architectural Comparisons

| Aspect | Manual Outbox (RabbitMQ) | CAP Framework (RabbitMQ/SQL Server) | Kafka Direct Path | CDC (Debezium + Kafka) |
| :--- | :--- | :--- | :--- | :--- |
| **Transaction Atomicity** | **Guaranteed** (Outbox and Entity saved in the same DB transaction) | **Guaranteed** (CAP enlists in local EF Core transaction) | **None** (Subject to the "Dual Write" failure) | **Guaranteed** (Events generated directly from DB Transaction Log) |
| **Broker Coupling** | Low (Bound to custom outbox publisher code) | Medium (Abstracted, but tied to CAP-supported transport) | High (Uses native `Confluent.Kafka` client) | None (Publisher only writes to Database) |
| **Application Overhead** | Medium (Requires background publisher and outbox table management) | Low (Handled by framework hooks) | Very Low (Direct asynchronous publish) | **None** on publishing side (Zero plumbing code) |
| **Latency** | Medium (Polling interval introduces delay, e.g., 1-5s) | Low (Fast background threads write to broker) | **Very Low** (Sub-millisecond direct broker call) | Low (Log scan delay + Kafka Connect latency, typically < 100ms) |
| **Operational Complexity** | Low (Classic database tables and RabbitMQ queues) | Medium (Extra tables in database, framework convention updates) | Low (Requires a Kafka broker and partition config) | **High** (Requires Kafka Connect, Debezium configuration, ZooKeeper) |
| **Distributed Tracing** | **Supported** (Correlation IDs can be stored in the outbox payload) | **Supported** (CAP supports header propagation) | **Supported** (Kafka headers carry tracing context) | **Broken** (Database tables lack HTTP context, breaking correlation) |

---

## 4. Current Architectural Review (Code Smells, Bottlenecks, Scalability & Security)

During our analysis of the codebase, we identified several structural, performance, scalability, and security issues:

### ⚠️ Code Smells
1. **Hardcoded Connections & Configuration Magic Strings**:
   - In **[OrdersCdcConsumerBackgroundService.cs](file:///D:/NotificationSystemDemo/src/Services/OrderService/Application/BackgroundServices/OrdersCdcConsumerBackgroundService.cs)**, the Kafka topic `"notification-system-demo.orders.cdc.dbo.Orders"` and consumer group `"notification-system-demo-orders-cdc-consumer"` are hardcoded. This makes it impossible to configure distinct topics or consumer groups per environment without code modification.
2. **Coupled Polly Policy Initialization**:
   - In **[OutboxPublisherBackgroundService.cs](file:///D:/NotificationSystemDemo/src/Services/OrderService/Application/BackgroundServices/OutboxPublisherBackgroundService.cs)**, the Polly resilience pipeline is created using a static helper `OrderPublisherResilience.Create(logger)`. This bypasses ASP.NET Core's dependency injection container, making unit testing/mocking difficult. It should be refactored to use Polly's registry via `ResiliencePipelineProvider`.
3. **Duplicated Serializer Settings**:
   - Multiple background consumers instantiate static `JsonSerializerOptions` (e.g., in **[DebeziumOutboxConsumerBackgroundService.cs](file:///D:/NotificationSystemDemo/src/Services/NotificationService/Application/BackgroundServices/DebeziumOutboxConsumerBackgroundService.cs)** and **[KafkaNotificationsConsumerBackgroundService.cs](file:///D:/NotificationSystemDemo/src/Services/NotificationService/Application/BackgroundServices/KafkaNotificationsConsumerBackgroundService.cs)**). These settings should be central shared assets in **[BuildingBlocks](file:///D:/NotificationSystemDemo/src/BuildingBlocks)**.

### ⚡ Performance Bottlenecks
1. **Database Polling Overhead**:
   - The **[OutboxPublisherBackgroundService.cs](file:///D:/NotificationSystemDemo/src/Services/OrderService/Application/BackgroundServices/OutboxPublisherBackgroundService.cs)** queries the database at a configured polling interval. Even when no new orders are placed, SQL Server must process the query. This wastes CPU cycles, impacts cache hit ratios, and places persistent I/O load on the database.
2. **Single-Threaded Sequential Processing in Basic CDC Consumer**:
   - **[OrdersCdcConsumerBackgroundService.cs](file:///D:/NotificationSystemDemo/src/Services/OrderService/Application/BackgroundServices/OrdersCdcConsumerBackgroundService.cs)** processes events inside a single `while` loop sequentially. If an external API call or database write takes 50ms, the max consumer throughput is capped at 20 messages per second.
3. **Database Write amplification in Inbox Pattern**:
   - The optimized consumer **[OrdersCdcConsumerOptimizedBackgroundService.cs](file:///D:/NotificationSystemDemo/src/Services/OrderService/Application/BackgroundServices/OrdersCdcConsumerOptimizedBackgroundService.cs)** checks and stores message IDs in the `CdcMessageInbox` table to achieve idempotency. Writing to a database table on *every single event* is an expensive operation that can saturate database writer queues.

### 📈 Scalability Issues
1. **Lack of Kafka Partitioning Design**:
   - Currently, Kafka topics are configured with a single partition. Since Kafka scales consumption by distributing partitions among consumers in a group, a single partition prevents scaling out. To scale, topics should be configured with multiple partitions (e.g., 10 partitions) and mapped using appropriate routing keys (such as `OrderId` hash).
2. **Infinite Data Growth (Outbox & Inbox Tables)**:
   - There is no cleanup strategy implemented for either the `OutboxMessages` or `CdcMessageInbox` tables. Over time, these tables will grow to millions of rows, leading to index fragmentation, increased memory usage, and deteriorating query performance. A background partition-cleanup or trimming service is necessary.
3. **Concurrency vs. Ordering Trade-offs**:
   - The concurrent batch execution in the optimized consumer uses `SemaphoreSlim` to process messages in parallel. In Kafka, ordering is guaranteed *within a partition*. When processing messages concurrently, order is lost. If an `UPDATE` event for an order finishes processing *before* its corresponding `CREATE` event, data inconsistency will occur.

### 🔒 Security Issues
1. **Hardcoded Plaintext Credentials**:
   - Plaintext passwords (e.g. `Str0ng!Passw0rd123`) are hardcoded in the `docker-compose.yml` and `appsettings.json` configuration files. In production, these must be replaced with Docker Secrets, environment variables, or a secure vaults system (such as Azure Key Vault or HashiCorp Vault).
2. **No Transport Layer Security (TLS/SSL)**:
   - Message brokers (RabbitMQ, Kafka) and databases are accessed via unencrypted TCP sockets. In a production cloud topology, this enables packet eavesdropping of database rows and integration event payloads. All traffic must be secured using TLS certificates.
3. **Default Credentials and Permissive Broker Policies**:
   - The RabbitMQ broker utilizes default guest logins, and Kafka allows anonymous SASL authentication. Production deployments require configuring distinct IAM roles, API keys, or SASL/SCRAM mechanism policies.
