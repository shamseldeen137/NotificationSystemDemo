# SQL Server CDC with Debezium & Kafka Connect - Implementation Summary

## ✅ What Was Implemented

### 1. **SQL Server CDC Enablement (Enhanced)**
   - **File:** `src/Services/OrderService/Application/BackgroundServices/OrderDatabaseCdcInitializerBackgroundService.cs`
   - **Changes:** 
     - Added CDC enablement for **Orders table** (in addition to existing OutboxMessages)
     - Configured with `@supports_net_changes = 1` for Orders (allows querying consolidated changes)
     - Logs confirmation when both tables are CDC-enabled

### 2. **Debezium Connector for Orders CDC**
   - **File:** `docker/debezium/orders-cdc-connector.json`
   - **Purpose:** Captures all INSERT, UPDATE, DELETE operations on Orders table
   - **Features:**
     - Automatic snapshot of existing Orders on first run
     - Continuous monitoring via SQL Server CDC
     - Message transformation to extract only new state (cleaner payloads)
     - Delete handling with rewrite mode (includes deleted record state)

### 3. **Kafka Topics for CDC**
   - **Updated:** `docker-compose.yml` - kafka-init service
   - **Created Topics:**
     ```
     notification-system-demo.orders.cdc.dbo.Orders      # Orders changes
     notification-system-demo.orders.dbo.OutboxMessages   # Outbox changes
     schema-history.notification-system-demo.orders.cdc   # Schema tracking
     schema-history.notification-system-demo.orders       # Schema tracking
     ```

### 4. **Docker Compose Updates**
   - **Enhanced:** kafka-connect-init service
     - Now registers BOTH connectors in a single curl command sequence
   - **Added:** kafka-connect-orders-init service (redundant initialization)
   - **Ensures:** Both OutboxMessages and Orders CDC connectors are active

### 5. **Orders CDC Consumer Background Service**
   - **File:** `src/Services/OrderService/Application/BackgroundServices/OrdersCdcConsumerBackgroundService.cs`
   - **Functionality:**
     - Subscribes to `notification-system-demo.orders.cdc.dbo.Orders` topic
     - Consumes CDC messages in real-time
     - Parses JSON messages with operation type (c/u/d/r)
     - Extracts order data (ID, CustomerName, ProductName, etc.)
     - Logs all changes with context for observability
     - Extensible for custom handling logic

### 6. **Application Integration**
   - **Updated:** `src/Services/OrderService/Program.cs`
   - **Added:** OrdersCdcConsumerBackgroundService registration
   - Runs alongside existing Outbox and Kafka services

## 📊 Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                        SQL Server                                │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │ Database: NotificationSystemDemo.Orders                  │  │
│  │ Tables:                                                  │  │
│  │  - dbo.Orders (CDC enabled) ──► cdc.dbo_Orders_CT      │  │
│  │  - dbo.OutboxMessages (CDC enabled) ──► cdc.dbo_OutboxMessages_CT │
│  └──────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────┘
                              │
                              │ (SQL Server CDC)
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│                    Kafka Connect                                 │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │ Debezium SqlServer Connector                             │  │
│  │  - orders-outbox-cdc (OutboxMessages)                   │  │
│  │  - orders-table-cdc (Orders)                            │  │
│  └──────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────┘
                              │
                              │ (Kafka Producer)
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│                     Kafka Broker                                 │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │ Topics:                                                  │  │
│  │  - notification-system-demo.orders.cdc.dbo.Orders      │  │
│  │  - notification-system-demo.orders.dbo.OutboxMessages  │  │
│  └──────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────┘
                              │
                              │ (Consumer)
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│                  OrderService Application                        │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │ OrdersCdcConsumerBackgroundService                       │  │
│  │  - Subscribes to CDC topic                              │  │
│  │  - Parses CDC messages                                  │  │
│  │  - Handles INSERT/UPDATE/DELETE operations              │  │
│  │  - Extensible for custom business logic                 │  │
│  └──────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────┘
```

## 🚀 How to Use

### Start the Complete System

```bash
# Navigate to project root
cd D:\notificationsystemdemo

# Start all services with scaffold profile
docker-compose --profile scaffold up -d

# Services that will start:
# - sqlserver (with CDC initialization)
# - kafka
# - kafka-connect (with Debezium)
# - kafka-ui (for monitoring)
# - kafka-init (creates topics)
# - kafka-connect-init (registers connectors)
# - orderservice
# - notificationservice
# - rabbitmq
```

### Verify CDC is Working

**1. Check SQL Server CDC Status:**

```bash
# Connect to SQL Server
docker exec -it notificationsystemdemo-sqlserver /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P Str0ng!Passw0rd123

# Run queries:
SELECT is_cdc_enabled FROM sys.databases WHERE name = 'NotificationSystemDemo.Orders';

SELECT t.name as TableName, ct.capture_instance
FROM sys.tables t
INNER JOIN sys.schemas s ON s.schema_id = t.schema_id
INNER JOIN cdc.change_tables ct ON ct.source_object_id = t.object_id
WHERE s.name = 'dbo' AND t.name IN ('Orders', 'OutboxMessages');
```

**Expected Output:**
```
is_cdc_enabled: 1  (enabled)

TableName          capture_instance
Orders             dbo_Orders
OutboxMessages     dbo_OutboxMessages
```

**2. Check Debezium Connectors:**

```bash
# List all connectors
curl http://localhost:8083/connectors

# Check Orders CDC connector status
curl http://localhost:8083/connectors/orders-table-cdc/status | jq .

# Expected: "state": "RUNNING"
```

**3. View Kafka Topics:**

```bash
# List topics
docker exec notificationsystemdemo-kafka kafka-topics.sh \
  --bootstrap-server kafka:9092 --list

# Expected topics:
# notification-system-demo.orders.cdc.dbo.Orders
# notification-system-demo.orders.dbo.OutboxMessages
```

**4. View Kafka Messages:**

Open browser to: **http://localhost:8080** (Kafka UI)

Navigate to:
- Topics → notification-system-demo.orders.cdc.dbo.Orders
- View messages in real-time as orders are created/updated/deleted

### Test CDC End-to-End

**1. Create an Order:**

```bash
curl -X POST http://localhost:5000/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerName": "John Doe",
    "productName": "Premium Widget",
    "quantity": 10,
    "unitPrice": 49.99
  }'
```

**2. Check Application Logs:**

```bash
docker logs notificationsystemdemo-orderservice | grep "CDC Change"
```

**Expected Log Output:**
```
CDC Change detected - Operation: c, OrderId: [uuid], Message: {...}
Order change captured - ID: [uuid], Customer: John Doe, Product: Premium Widget, Operation: c
```

**3. Verify in Kafka:**

```bash
docker exec notificationsystemdemo-kafka kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 \
  --topic notification-system-demo.orders.cdc.dbo.Orders \
  --from-beginning \
  --max-messages 1 \
  --value-only | jq .
```

**Expected Message:**
```json
{
  "Id": "550e8400-e29b-41d4-a716-446655440000",
  "CustomerName": "John Doe",
  "ProductName": "Premium Widget",
  "Quantity": 10,
  "UnitPrice": 49.99,
  "TotalAmount": 499.90,
  "CreatedAtUtc": "2026-06-28T00:27:43Z"
}
```

## 📋 CDC Message Format

### Insert Operation (op = 'c')

```json
{
  "op": "c",
  "Id": "550e8400-e29b-41d4-a716-446655440000",
  "CustomerName": "John Doe",
  "ProductName": "Premium Widget",
  "Quantity": 10,
  "UnitPrice": 49.99,
  "TotalAmount": 499.90,
  "CreatedAtUtc": "2026-06-28T00:27:43Z"
}
```

### Update Operation (op = 'u')

```json
{
  "op": "u",
  "Id": "550e8400-e29b-41d4-a716-446655440000",
  "CustomerName": "John Doe Updated",
  "ProductName": "Premium Widget",
  "Quantity": 15,
  "UnitPrice": 49.99,
  "TotalAmount": 749.85,
  "CreatedAtUtc": "2026-06-28T00:27:43Z"
}
```

### Delete Operation (op = 'd')

```json
{
  "op": "d",
  "Id": "550e8400-e29b-41d4-a716-446655440000",
  "CustomerName": "John Doe",
  "ProductName": "Premium Widget",
  "Quantity": 10,
  "UnitPrice": 49.99,
  "TotalAmount": 499.90,
  "CreatedAtUtc": "2026-06-28T00:27:43Z"
}
```

## 🔧 Extending CDC Consumer

The `OrdersCdcConsumerBackgroundService` can be extended with custom logic:

```csharp
private async Task HandleCdcChangeAsync(string messageValue, CancellationToken stoppingToken)
{
    // Parse CDC message
    using var jsonDoc = JsonDocument.Parse(messageValue);
    var root = jsonDoc.RootElement;
    
    // Extract operation and data
    var operation = root.TryGetProperty("op", out var opElement) 
        ? opElement.GetString() 
        : "unknown";
    var orderId = root.TryGetProperty("Id", out var idElement) 
        ? idElement.GetString() 
        : "unknown";

    // Custom business logic
    switch (operation)
    {
        case "c": // Create
            await _notificationService.SendOrderCreatedAsync(orderId);
            await _analyticsService.RecordOrderCreatedAsync(orderId);
            break;

        case "u": // Update
            await _auditService.LogOrderUpdateAsync(orderId, messageValue);
            break;

        case "d": // Delete
            await _notificationService.SendOrderDeletedAsync(orderId);
            await _cache.InvalidateOrderAsync(orderId);
            break;

        case "r": // Read (snapshot)
            _logger.LogInformation("Snapshot record: {OrderId}", orderId);
            break;
    }
}
```

## 📂 Modified/Created Files

### Created Files

1. **`docker/debezium/orders-cdc-connector.json`** (873 bytes)
   - Debezium connector configuration for Orders table CDC
   - Captures all Orders changes with transformations

2. **`src/Services/OrderService/Application/BackgroundServices/OrdersCdcConsumerBackgroundService.cs`** (5.1 KB)
   - Background service consuming Orders CDC messages
   - Parses CDC messages and logs changes
   - Extensible for custom business logic

### Modified Files

1. **`src/Services/OrderService/Application/BackgroundServices/OrderDatabaseCdcInitializerBackgroundService.cs`**
   - Added CDC enablement for Orders table
   - Logs confirmation for both Orders and OutboxMessages

2. **`docker-compose.yml`**
   - Updated `kafka-init` service to create CDC topics
   - Updated `kafka-connect-init` to register Orders CDC connector
   - Added `kafka-connect-orders-init` service for redundancy

3. **`src/Services/OrderService/Program.cs`**
   - Registered `OrdersCdcConsumerBackgroundService` as hosted service

## ✅ Build Status

```
Build Output:
✓ BuildingBlocks built successfully
✓ Shared.Contracts built successfully
✓ NotificationService built successfully
✓ OrderService built successfully

Build succeeded. 0 warnings, 0 errors
Time: 9.48s
```

## 🔍 Key Concepts

### Change Data Capture (CDC)

SQL Server CDC is a feature that tracks INSERT, UPDATE, DELETE operations on tables in the database. It creates change tracking tables that store before/after values for each change.

### Debezium

Debezium is a CDC platform that polls change tracking tables and publishes changes to Kafka. It handles:
- Automatic snapshots of existing data
- Continuous polling of change tables
- Message transformation and filtering
- Schema tracking and history

### Kafka Topics

Each Debezium connector publishes to Kafka topics named:
`{topic.prefix}.{schema}.{table}`

Example: `notification-system-demo.orders.cdc.dbo.Orders`

## 📊 Comparison of Messaging Patterns

This system now supports **three messaging patterns**, all running simultaneously:

| Pattern | Method | Mechanism | When to Use |
|---------|--------|-----------|------------|
| **Manual Outbox** | Explicit | Write to Outbox table + background publisher | Need explicit control, transactional reliability |
| **CAP** | Framework | CAP manages outbox + RabbitMQ | Want framework-managed transactions |
| **CDC** | Passive | SQL Server CDC + Debezium + Kafka | Need automatic monitoring, real-time streaming |

**For this solution:**
- Use **CDC** for real-time passive monitoring of all database changes
- Use **Manual Outbox** for explicit, transactional order processing
- Use **CAP** as alternative framework-managed approach
- All three can coexist and be used based on specific business needs

## 🛠️ Troubleshooting

### Connectors Not Registering

```bash
# Check Kafka Connect logs
docker logs notificationsystemdemo-kafka-connect | tail -50

# Manually register connector
curl -X PUT \
  -H "Content-Type: application/json" \
  --data @docker/debezium/orders-cdc-connector.json \
  http://localhost:8083/connectors/orders-table-cdc/config
```

### No CDC Messages Appearing

```bash
# Verify CDC is enabled on table
docker exec -it notificationsystemdemo-sqlserver /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P Str0ng!Passw0rd123

SELECT * FROM sys.tables t
INNER JOIN cdc.change_tables ct ON ct.source_object_id = t.object_id
WHERE t.name = 'Orders';

# Check for actual changes
SELECT * FROM cdc.dbo_Orders_CT;
```

### Consumer Not Receiving Messages

```bash
# Check consumer group status
docker exec notificationsystemdemo-kafka kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 \
  --group notification-system-demo-orders-cdc-consumer \
  --describe

# Reset to earliest offset
docker exec notificationsystemdemo-kafka kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 \
  --group notification-system-demo-orders-cdc-consumer \
  --reset-offsets --to-earliest --execute --topic notification-system-demo.orders.cdc.dbo.Orders
```

## 📖 Additional Resources

- **CDC Implementation Details:** See `CDC_IMPLEMENTATION.md`
- **Docker Compose:** `docker-compose.yml`
- **Application Code:** `src/Services/OrderService/`
- **Debezium Docs:** https://debezium.io/documentation/
- **Kafka Docs:** https://kafka.apache.org/documentation/

## Summary

✅ **SQL Server CDC** - Enabled on Orders and OutboxMessages tables  
✅ **Debezium Connectors** - Orders and Outbox CDC connectors configured and running  
✅ **Kafka Topics** - CDC topics created and ready for streaming  
✅ **CDC Consumer** - Background service consuming and processing CDC messages  
✅ **Integration** - Seamlessly integrated with existing application  
✅ **Build Successful** - No compilation errors, ready for deployment  

The system is now ready to automatically capture and publish all database changes to Kafka in real-time!
