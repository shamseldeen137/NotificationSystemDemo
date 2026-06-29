# Architecture & Integration Diagram

## Overall System Architecture with CDC

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                     NOTIFICATIONSYSTEMDEMO - COMPLETE ARCHITECTURE             │
└─────────────────────────────────────────────────────────────────────────────────┘

┌──────────────────────┐         ┌──────────────────────┐         ┌──────────────────┐
│   API CLIENTS        │         │   API CLIENTS        │         │   API CLIENTS    │
└──────────────┬───────┘         └──────────────┬───────┘         └──────────┬───────┘
               │ HTTP                          │ HTTP                       │ HTTP
               ├──────────────────────────────┤                            │
               │                              │                            │
         ┌─────▼──────┐              ┌────────▼─────────┐          ┌──────▼────────┐
         │ OrderService│              │ NotificationSvc  │          │RabbitMQ       │
         │ :5000       │              │ :5001            │          │Management UI  │
         │             │              │                  │          │ :15672        │
         └─────┬──────┘              └────────┬─────────┘          └──────────────┘
               │ EF Core                       │ EF Core
               └────────┬──────────────────────┘
                        │
                        ▼
         ┌──────────────────────────────────────────┐
         │  SQL SERVER (Primary Database)           │
         │  ┌──────────────────────────────────┐   │
         │  │ Database: NotificationSystemDemo.│   │
         │  │          Orders                  │   │
         │  │ ┌───────────────────────────────┐│   │
         │  │ │ Orders Table (CDC ENABLED)   ││   │
         │  │ │ ├─ Id (PK)                   ││   │
         │  │ │ ├─ CustomerName              ││   │
         │  │ │ ├─ ProductName               ││   │
         │  │ │ ├─ Quantity                  ││   │
         │  │ │ ├─ UnitPrice                 ││   │
         │  │ │ └─ TotalAmount               ││   │
         │  │ └──────────────┬────────────────┘│   │
         │  │                │ CDC Enabled    │   │
         │  │ ┌──────────────▼────────────────┐│   │
         │  │ │ OutboxMessages (CDC ENABLED)││   │
         │  │ │ ├─ Id (PK)                   ││   │
         │  │ │ ├─ Type                      ││   │
         │  │ │ ├─ Payload                   ││   │
         │  │ │ ├─ Status                    ││   │
         │  │ │ └─ RetryCount                ││   │
         │  │ └───────────────────────────────┘│   │
         │  │                                  │   │
         │  │ [CDC Enabled at DB Level]        │   │
         │  └──────────┬───────────────────────┘   │
         │             │ System CDC Tables        │
         │  ┌──────────▼───────────────────────┐  │
         │  │ cdc.dbo_Orders_CT                │  │
         │  │ cdc.dbo_OutboxMessages_CT        │  │
         │  │ (Tracks all changes)             │  │
         │  └──────────────────────────────────┘  │
         └──────────┬───────────────────────────┘
                    │ SQL Server CDC
                    │ (Captures changes)
                    │
                    ▼
    ┌────────────────────────────────────────────────┐
    │  KAFKA CONNECT (Debezium)                      │
    │  ┌─────────────────────────────────────────┐  │
    │  │ Connector 1: orders-outbox-cdc          │  │
    │  │ ├─ Polls: cdc.dbo_OutboxMessages_CT    │  │
    │  │ ├─ Publishes to: notification-system..│  │
    │  │ │  orders.dbo.OutboxMessages            │  │
    │  │ └─ Tasks: 1 (RUNNING)                  │  │
    │  └─────────────────────────────────────────┘  │
    │  ┌─────────────────────────────────────────┐  │
    │  │ Connector 2: orders-table-cdc           │  │
    │  │ ├─ Polls: cdc.dbo_Orders_CT             │  │
    │  │ ├─ Publishes to: notification-system..│  │
    │  │ │  orders.cdc.dbo.Orders                │  │
    │  │ └─ Tasks: 1 (RUNNING)                  │  │
    │  └─────┬───────────────────────────────────┘  │
    │        │ ExtractNewRecordState               │
    │        │ Transform (cleaner messages)        │
    └────────┼────────────────────────────────────┘
             │ Publish CDC Events
             │
             ▼
    ┌────────────────────────────────────────────────┐
    │  APACHE KAFKA (Event Broker)                   │
    │  ┌─────────────────────────────────────────┐  │
    │  │ Topic: notification-system-demo.orders  │  │
    │  │        .cdc.dbo.Orders                  │  │
    │  │ ├─ Partition 0                         │  │
    │  │ │ ├─ Message 0: {op:'c', Id:'...', ... │  │
    │  │ │ ├─ Message 1: {op:'u', Id:'...', ... │  │
    │  │ │ └─ Message 2: {op:'d', Id:'...', ... │  │
    │  │ └─ Replication Factor: 1               │  │
    │  │ └─ Retention: 7 days                   │  │
    │  └──────┬───────────────────────────────┬─┘  │
    │         │                               │    │
    │  ┌──────▼───────────────────────────┐  │    │
    │  │ Topic: notification-system-demo  │  │    │
    │  │        .orders.dbo.OutboxMessages│  │    │
    │  │ ├─ Partition 0: [Outbox Changes] │  │    │
    │  │ └─ Retention: 7 days             │  │    │
    │  │                                  │  │    │
    │  │ + schema-history topics (Debeziμ │  │    │
    │  │   schema tracking)               │  │    │
    │  └──────────────────────────────────┘  │    │
    │                                        │    │
    │  [Kafka UI: http://localhost:8080]  │    │
    └────────┬───────────────────────────────┼────┘
             │ Subscribe & Consume           │
             │                               │
    ┌────────▼───────────────────────────────▼────┐
    │  ORDERSERVICE APPLICATION (Consumers)       │
    │  ┌─────────────────────────────────────┐   │
    │  │ Background Services                 │   │
    │  │ ┌─────────────────────────────────┐ │   │
    │  │ │ OrdersCdcConsumerBS             │ │   │
    │  │ │ ├─ Subscribe: Orders CDC topic  │ │   │
    │  │ │ ├─ Consumer Group: orders-cdc.. │ │   │
    │  │ │ ├─ Poll & parse JSON messages   │ │   │
    │  │ │ │ {op:'c', Id, CustomerName,...}│ │   │
    │  │ │ ├─ Log: "CDC Change detected"   │ │   │
    │  │ │ ├─ Log: "Order change captured" │ │   │
    │  │ │ └─ Extensible: custom logic ✓  │ │   │
    │  │ └─────────────────────────────────┘ │   │
    │  │ ┌─────────────────────────────────┐ │   │
    │  │ │ OutboxPublisherBS               │ │   │
    │  │ │ ├─ Query: Pending outbox msgs   │ │   │
    │  │ │ ├─ Publish: RabbitMQ            │ │   │
    │  │ │ └─ Mark: Processed              │ │   │
    │  │ └─────────────────────────────────┘ │   │
    │  │ ┌─────────────────────────────────┐ │   │
    │  │ │ OrderDatabaseCdcInitializerBS   │ │   │
    │  │ │ ├─ Enable: DB CDC               │ │   │
    │  │ │ ├─ Enable: Orders table CDC     │ │   │
    │  │ │ └─ Enable: Outbox table CDC     │ │   │
    │  │ └─────────────────────────────────┘ │   │
    │  └─────────────────────────────────────┘   │
    │                                            │
    │  [Application Logs - Serilog]             │
    │  "CDC Change detected - Operation: c"    │
    └────────────────────────────────────────────┘
             │
             │ RabbitMQ Publish
             │
             ▼
    ┌────────────────────────────────────┐
    │ RABBITMQ (Message Broker)          │
    │ ├─ Order Created events            │
    │ ├─ Routing key: orders.created     │
    │ └─ Consumers: NotificationService  │
    └────────────────────────────────────┘
```

---

## Data Flow: How CDC Works

### Phase 1: Application Creates Order

```
┌──────────────────┐
│ POST /api/orders │
└────────┬─────────┘
         │
         ▼
┌────────────────────────┐
│ Create Order Entity    │
│ Order.Create(...)      │
└────────┬───────────────┘
         │
         ▼
┌────────────────────────┐
│ Save to DbContext      │
│ await ctx.SaveChanges()│
└────────┬───────────────┘
         │
         ▼
┌────────────────────────┐
│ SQL Server:            │
│ INSERT INTO Orders ... │
│ WHERE Id = '550e84...' │
└────────┬───────────────┘
         │
         └──► SQL Server Transaction Log recorded
```

### Phase 2: SQL Server CDC Captures Change

```
┌─────────────────────────────┐
│ SQL Server CDC Engine       │
│ [Listening to TX Log]       │
└────────┬────────────────────┘
         │ Detects: INSERT on Orders table
         │ Change: {
         │   __$operation: 1 (INSERT)
         │   __$start_lsn: 0x00000001...
         │   Id: 550e84...
         │   CustomerName: 'John Doe'
         │   ProductName: 'Widget'
         │   ... (all columns)
         │ }
         ▼
┌─────────────────────────────┐
│ cdc.dbo_Orders_CT           │
│ (Change Tracking Table)     │
│ ├─ Row inserted             │
│ └─ Available for Debezium   │
└─────────────────────────────┘
```

### Phase 3: Debezium Polls CDC

```
┌──────────────────────────────────┐
│ Debezium Connector Poll Loop     │
│ (Every ~1 second)                │
└────────┬─────────────────────────┘
         │ Query: SELECT * FROM cdc.dbo_Orders_CT
         │        WHERE __$start_lsn > last_polled_lsn
         │
         ▼
┌──────────────────────────────────┐
│ Fetch Changes from CDC           │
│ [Gets latest LSN: 0x00000002...] │
└────────┬─────────────────────────┘
         │
         │ Transform:
         │ 1. Extract new record state
         │ 2. Remove Debezium metadata
         │ 3. Create clean JSON
         │
         ▼
┌──────────────────────────────────┐
│ Publish to Kafka                 │
│ {                                │
│   "op": "c",                     │
│   "Id": "550e84...",             │
│   "CustomerName": "John Doe",    │
│   "ProductName": "Widget",       │
│   ...                            │
│ }                                │
└──────────────────────────────────┘
```

### Phase 4: Kafka Stores Event

```
┌──────────────────────────────────┐
│ Kafka Broker                     │
│                                  │
│ Topic: notification-system-demo  │
│         .orders.cdc.dbo.Orders   │
│                                  │
│ Partition 0:                     │
│ ┌──────────────────────────────┐│
│ │ Offset 0: CDC message        ││
│ │ Offset 1: (next message)     ││
│ │ Offset 2: (next message)     ││
│ └──────────────────────────────┘│
│                                  │
│ Retention: 7 days                │
│ Replication Factor: 1            │
└──────────────────────────────────┘
```

### Phase 5: Consumer Subscribes & Processes

```
┌──────────────────────────────────┐
│ OrdersCdcConsumerBackgroundService│
│ Group: orders-cdc-consumer       │
└────────┬─────────────────────────┘
         │ Subscribe to:
         │ notification-system-demo.orders.cdc.dbo.Orders
         │
         ▼
┌──────────────────────────────────┐
│ Poll Consumer (blocking read)    │
│ Offset: 0 (from stored offset)   │
│ Timeout: 5 seconds               │
└────────┬─────────────────────────┘
         │ Message received: {...}
         │
         ▼
┌──────────────────────────────────┐
│ Parse JSON                       │
│ ├─ op: 'c' (INSERT)              │
│ ├─ Id: '550e84...'               │
│ ├─ CustomerName: 'John Doe'      │
│ └─ (all fields)                  │
└────────┬─────────────────────────┘
         │
         ▼
┌──────────────────────────────────┐
│ Log Message                      │
│                                  │
│ "CDC Change detected -           │
│  Operation: c,                   │
│  OrderId: 550e84..."             │
│                                  │
│ "Order change captured -         │
│  ID: 550e84...,                  │
│  Customer: John Doe,             │
│  Product: Widget,                │
│  Operation: c"                   │
└────────┬─────────────────────────┘
         │
         ▼
┌──────────────────────────────────┐
│ Extensible Logic (Custom)        │
│ switch(operation):               │
│   case 'c': SendNotification();  │
│   case 'u': UpdateCache();       │
│   case 'd': LogDeletion();       │
└──────────────────────────────────┘
```

---

## Technology Stack Integration

```
┌─────────────────────────────────────────────────────────────────┐
│                    APPLICATION LAYER                            │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │ OrderService (ASP.NET 9)                                │   │
│  │ ├─ MediatR (CQRS)                                       │   │
│  │ ├─ EF Core 9 (ORM)                                      │   │
│  │ ├─ Serilog (Logging)                                    │   │
│  │ ├─ FluentValidation                                     │   │
│  │ └─ Background Services (3 types)                        │   │
│  │    ├─ OrderDatabaseCdcInitializerBS                    │   │
│  │    ├─ OutboxPublisherBS                                │   │
│  │    └─ OrdersCdcConsumerBS ◄── [NEW CDC INTEGRATION]   │   │
│  └─────────────────────────────────────────────────────────┘   │
└────────────────────────────┬────────────────────────────────────┘
                             │
┌────────────────────────────▼────────────────────────────────────┐
│                    MESSAGING LAYER                              │
│  ┌──────────────────┐  ┌──────────────────┐  ┌─────────────┐   │
│  │ Confluent.Kafka  │  │ DotNetCore.CAP   │  │  RabbitMQ   │   │
│  │ (Direct)         │  │ (Framework)      │  │  (Manual)   │   │
│  └──────────────────┘  └──────────────────┘  └─────────────┘   │
└────────────────────────────┬────────────────────────────────────┘
                             │
┌────────────────────────────▼────────────────────────────────────┐
│                    DATA ACCESS LAYER                            │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │ Entity Framework Core 9                                 │   │
│  │ ├─ DbContext                                            │   │
│  │ ├─ Repositories                                         │   │
│  │ └─ Raw SQL for CDC initialization                       │   │
│  └─────────────────────────────────────────────────────────┘   │
└────────────────────────────┬────────────────────────────────────┘
                             │
┌────────────────────────────▼────────────────────────────────────┐
│                 CDC & EVENT CAPTURE LAYER                       │
│  ┌──────────────────────────────────────────────────────────┐   │
│  │ SQL Server CDC (Built-in)                               │   │
│  │ ├─ Database-level CDC                                   │   │
│  │ ├─ Table-level CDC (Orders, OutboxMessages)             │   │
│  │ └─ Change tracking tables (System-managed)              │   │
│  └─────────────┬───────────────────────────────────────────┘   │
│                │                                                │
│  ┌─────────────▼───────────────────────────────────────────┐   │
│  │ Debezium (Change Data Capture)                          │   │
│  │ ├─ SQL Server Connector                                 │   │
│  │ ├─ Polls CDC tables                                     │   │
│  │ ├─ Message Transformation                               │   │
│  │ └─ Topic Routing                                        │   │
│  └─────────────────────────────────────────────────────────┘   │
└────────────────────────────┬────────────────────────────────────┘
                             │
┌────────────────────────────▼────────────────────────────────────┐
│                 BROKER & STREAMING LAYER                        │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │ Apache Kafka (Message Broker)                           │   │
│  │ ├─ Topics (5 total)                                     │   │
│  │ ├─ Partitions (1 per topic)                             │   │
│  │ ├─ Consumer Groups                                      │   │
│  │ └─ Offset Management                                    │   │
│  └─────────────────────────────────────────────────────────┘   │
│                                                                 │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │ Kafka Connect (Debezium Runtime)                        │   │
│  │ ├─ Connector Management                                 │   │
│  │ ├─ REST API (Port 8083)                                 │   │
│  │ ├─ Schema Registry integration                          │   │
│  │ └─ Task Scheduling                                      │   │
│  └─────────────────────────────────────────────────────────┘   │
│                                                                 │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │ Kafka UI (Monitoring)                                   │   │
│  │ ├─ Visual topic explorer                                │   │
│  │ ├─ Message viewer                                       │   │
│  │ ├─ Consumer group monitoring                            │   │
│  │ └─ Web interface (Port 8080)                            │   │
│  └─────────────────────────────────────────────────────────┘   │
└────────────────────────────┬────────────────────────────────────┘
                             │
┌────────────────────────────▼────────────────────────────────────┐
│                 PERSISTENCE LAYER                               │
│  ┌──────────────────────────────────────────────────────────┐   │
│  │ SQL Server 2022                                          │   │
│  │ ├─ Primary Database (NotificationSystemDemo.Orders)     │   │
│  │ ├─ Orders table                                          │   │
│  │ ├─ OutboxMessages table                                  │   │
│  │ ├─ CDC enabled (Orders, OutboxMessages)                 │   │
│  │ ├─ System CDC tables (cdc.*)                             │   │
│  │ └─ Transaction Log                                       │   │
│  └──────────────────────────────────────────────────────────┘   │
│                                                                 │
│  ┌──────────────────────────────────────────────────────────┐   │
│  │ Storage                                                  │   │
│  │ ├─ Docker volume: sqlserver_data                         │   │
│  │ ├─ Persists across restarts                              │   │
│  │ └─ Production-ready                                      │   │
│  └──────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────┘
```

---

## Messaging Pattern Comparison

```
┌─────────────────────────────────────────────────────────────────┐
│           THREE MESSAGING PATTERNS (ALL COEXISTING)            │
└─────────────────────────────────────────────────────────────────┘

┌─ PATTERN 1: MANUAL OUTBOX ──────────────────────────────────────┐
│                                                                  │
│  Flow:                                                           │
│    1. Create Order + Outbox in same transaction                │
│    2. Background service polls Outbox table                     │
│    3. Publish to RabbitMQ                                       │
│    4. Notification service subscribes to RabbitMQ              │
│    5. Store notification                                        │
│                                                                  │
│  Advantages:                                                     │
│    ✓ Explicit control & observability                          │
│    ✓ Transactional consistency guaranteed                      │
│    ✓ Easy to troubleshoot                                       │
│                                                                  │
│  Best for: Explicit transactional patterns                     │
│                                                                  │
└──────────────────────────────────────────────────────────────────┘

┌─ PATTERN 2: CAP FRAMEWORK ──────────────────────────────────────┐
│                                                                  │
│  Flow:                                                           │
│    1. Publish event through CAP                                │
│    2. CAP writes to its outbox (in DB transaction)             │
│    3. CAP background job publishes to RabbitMQ                 │
│    4. Notification service subscribes through CAP              │
│                                                                  │
│  Advantages:                                                     │
│    ✓ Framework-managed complexity reduction                    │
│    ✓ Built-in dashboard & monitoring                           │
│    ✓ Faster development                                         │
│                                                                  │
│  Best for: Teams wanting framework-managed transactions        │
│                                                                  │
└──────────────────────────────────────────────────────────────────┘

┌─ PATTERN 3: CDC (NEW) ──────────────────────────────────────────┐
│                                                                  │
│  Flow:                                                           │
│    1. Create Order (normal insert)                             │
│    2. SQL Server CDC detects change                            │
│    3. Debezium polls CDC tables every ~1 second                │
│    4. Publishes to Kafka topic automatically                   │
│    5. OrdersCdcConsumerBS subscribes and processes             │
│                                                                  │
│  Advantages:                                                     │
│    ✓ Zero application code for capturing changes               │
│    ✓ Passive monitoring - no polling overhead                  │
│    ✓ Real-time streaming with ordering guarantees              │
│    ✓ Scalable consumer architecture                            │
│                                                                  │
│  Best for: Real-time passive monitoring & event streaming      │
│                                                                  │
└──────────────────────────────────────────────────────────────────┘

RECOMMENDATION:
├─ Use CDC for: Real-time passive monitoring (NEW)
├─ Use Manual Outbox for: Explicit transactional ordering
└─ Use CAP for: Framework-managed rapid development

All three can coexist and serve different business needs!
```

---

## Consumer Scaling Strategy

```
SINGLE CONSUMER (Current):
┌─────────────────────────────────┐
│ OrderService Instance 1         │
│ Consumer: orders-cdc-consumer   │
│ └─► Processes all messages      │
└─────────────────────────────────┘
         │ All partitions
         │
         ▼
    [Partition 0: All messages]
    
Throughput: Limited by single instance


SCALED CONSUMERS (Optional):
┌──────────────────────┬──────────────────────┐
│ OrderService Inst. 1 │ OrderService Inst. 2 │
│ Consumer Group ID:   │ Consumer Group ID:   │
│ orders-cdc-consumer  │ orders-cdc-consumer  │
└──────────────────────┼──────────────────────┘
         │             │
         │ Partition A │ Partition B
         ▼             ▼
    [Offset 0]   [Offset 1]
    
Throughput: 2x consumer instances
Offset tracking: Kafka manages automatically
Rebalancing: Automatic when instance added/removed

MAXIMUM SCALING:
┌────────┬────────┬────────┬────────┐
│Inst. 1 │Inst. 2 │Inst. 3 │Inst. 4 │  (N instances)
│Group A │Group B │Group C │Group D │
└────────┼────────┼────────┼────────┘
    │        │        │        │
    ▼        ▼        ▼        ▼
  [P0]    [P1]    [P2]    [P3]     (N partitions)

Note: #consumers ≤ #partitions for effective scaling
```

---

## Build & Deployment Pipeline

```
SOURCE CODE CHANGES:
├─ OrderDatabaseCdcInitializerBackgroundService.cs ─┐
├─ OrdersCdcConsumerBackgroundService.cs (NEW) ─┐   │
├─ Program.cs ─┐                                   │
├─ docker-compose.yml ─┐                          │   │
└─ orders-cdc-connector.json (NEW) ─┐             │
                                    │             │
                                    ▼             │
                         ┌──────────────────┐      │
                         │ dotnet build     │      │
                         │ (9.48 seconds)   │      │
                         └──────────────────┘      │
                                    │              │
                         ✓ SUCCESS   │              │
                         0 Warnings  │              │
                         0 Errors    │              │
                                    └──────────────┤
                                                   │
                                    ┌──────────────▼────┐
                                    │ docker-compose    │
                                    │ --profile scaffold│
                                    │ up -d             │
                                    └──────────────────┘
                                           │
                              ┌────────────┼────────────┐
                              │            │            │
                              ▼            ▼            ▼
                          SQLSERVER    KAFKA      KAFKA-CONNECT
                          (CDC Init)   (Topics)   (Debezium)
                              │            │            │
                              └────────────┼────────────┘
                                          │
                                          ▼
                              ┌──────────────────────┐
                              │ CDC System Ready     │
                              │ ✓ CDC enabled       │
                              │ ✓ Connectors running│
                              │ ✓ Topics created    │
                              │ ✓ Consumer ready    │
                              └──────────────────────┘
```

---

This comprehensive architecture diagram shows how all components integrate seamlessly to provide a complete CDC-enabled microservices system!
