# SQL Server CDC with Debezium and Kafka Connect Integration

## Overview

This implementation enables Change Data Capture (CDC) on SQL Server tables and automatically publishes database changes to Apache Kafka using Debezium and Kafka Connect. The system captures changes from:

1. **Orders Table** - Direct table CDC for real-time order changes
2. **OutboxMessages Table** - Outbox pattern implementation for transactional consistency

## Architecture

```
SQL Server Database
    ├── Orders Table (CDC enabled)
    ├── OutboxMessages Table (CDC enabled)
    └── CDC Change Tables

    ↓ (Debezium Connector)

Kafka Topics
    ├── notification-system-demo.orders.cdc.dbo.Orders (Orders CDC changes)
    └── notification-system-demo.orders.dbo.OutboxMessages (Outbox CDC changes)

    ↓ (Background Service Consumer)

Application Logic
    └── OrdersCdcConsumerBackgroundService (processes changes in real-time)
```

## Components

### 1. SQL Server CDC Enablement

**File:** `OrderDatabaseCdcInitializerBackgroundService.cs`

Automatically enables CDC at database and table levels:

```csharp
// Enables CDC on the database
EXEC sys.sp_cdc_enable_db;

// Enables CDC on Orders table with net changes support
EXEC sys.sp_cdc_enable_table
    @source_schema = N'dbo',
    @source_name = N'Orders',
    @role_name = NULL,
    @supports_net_changes = 1;

// Enables CDC on OutboxMessages table
EXEC sys.sp_cdc_enable_table
    @source_schema = N'dbo',
    @source_name = N'OutboxMessages',
    @role_name = NULL,
    @supports_net_changes = 0;
```

**Why this matters:**
- CDC must be enabled at database level before enabling on individual tables
- `@supports_net_changes = 1` on Orders allows querying net changes (final state after multiple operations)
- CDC creates internal system tables (`cdc.lsn_time_mapping`, `cdc.dbo_Orders_CT`, etc.) that track all changes

### 2. Debezium Connectors

**Files:**
- `docker/debezium/orders-outbox-connector.json` - Captures OutboxMessages changes
- `docker/debezium/orders-cdc-connector.json` - Captures Orders table changes

**Configuration Details:**

```json
{
  "connector.class": "io.debezium.connector.sqlserver.SqlServerConnector",
  "database.hostname": "sqlserver",
  "database.port": "1433",
  "database.user": "sa",
  "database.password": "Str0ng!Passw0rd123",
  "database.names": "NotificationSystemDemo.Orders",
  "topic.prefix": "notification-system-demo.orders.cdc",
  "table.include.list": "dbo.Orders",
  "snapshot.mode": "initial",
  "schema.history.internal.kafka.bootstrap.servers": "kafka:9092",
  "transforms": "unwrap",
  "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
  "transforms.unwrap.drop.tombstones": "true",
  "transforms.unwrap.delete.handling.mode": "rewrite"
}
```

**Key Properties:**

| Property | Purpose |
|----------|---------|
| `connector.class` | Specifies SQL Server connector (Debezium) |
| `table.include.list` | Tables to monitor for changes |
| `topic.prefix` | Prefix for generated Kafka topics |
| `snapshot.mode` | `initial` = capture current state before streaming changes |
| `transforms.unwrap.type` | Extracts new record state (filters out internal metadata) |
| `transforms.unwrap.delete.handling.mode` | How to represent deleted rows (`rewrite` = include before/after) |

### 3. Kafka Topics

Created automatically by kafka-init service:

```bash
# Orders CDC changes topic
notification-system-demo.orders.cdc.dbo.Orders

# OutboxMessages CDC changes topic
notification-system-demo.orders.dbo.OutboxMessages

# Schema history topics (Debezium internal)
schema-history.notification-system-demo.orders.cdc
schema-history.notification-system-demo.orders
```

**Topic Naming:** `{topic.prefix}.{schema}.{table}`

### 4. CDC Consumer Background Service

**File:** `OrdersCdcConsumerBackgroundService.cs`

Consumes CDC messages from Kafka and processes them:

```csharp
public sealed class OrdersCdcConsumerBackgroundService : BackgroundService
{
    // Subscribes to: notification-system-demo.orders.cdc.dbo.Orders
    // Processes: INSERT, UPDATE, DELETE operations
    // Logs: All changes with operation type and affected order data
}
```

**Processing Logic:**

1. **Connect to Kafka** with consumer group `notification-system-demo-orders-cdc-consumer`
2. **Subscribe** to Orders CDC topic
3. **Parse CDC Message:**
   ```json
   {
     "op": "u",  // Operation: c=create, u=update, d=delete, r=read
     "Id": "order-uuid",
     "CustomerName": "John Doe",
     "ProductName": "Product A",
     "Quantity": 5,
     "UnitPrice": 100.00,
     "TotalAmount": 500.00,
     "CreatedAtUtc": "2026-06-28T00:00:00Z"
   }
   ```
4. **Handle Change:** Log and process based on operation type
5. **Extensibility:** Custom logic can be added in `HandleCdcChangeAsync` method

## Data Flow

### Insert Operation

```
1. Application inserts Order record
    ↓
2. SQL Server CDC detects change and adds to change tracking table
    ↓
3. Debezium connector polls CDC tables
    ↓
4. Message published to Kafka topic:
   {
     "op": "c",  // Create
     "Id": "new-uuid",
     "CustomerName": "Alice",
     ...
   }
    ↓
5. OrdersCdcConsumerBackgroundService consumes and logs:
   "Order created - ID: new-uuid, Customer: Alice..."
```

### Update Operation

```
1. Application updates Order record
    ↓
2. SQL Server CDC detects change (before/after values tracked)
    ↓
3. Debezium publishes UPDATE message:
   {
     "op": "u",  // Update
     "Id": "existing-uuid",
     "CustomerName": "Alice Updated",
     ...
   }
    ↓
4. Consumer logs updated values
```

### Delete Operation

```
1. Application deletes Order record
    ↓
2. SQL Server CDC records deletion
    ↓
3. Debezium publishes DELETE message:
   {
     "op": "d",  // Delete (if delete.handling.mode = "rewrite")
     "Id": "deleted-uuid",
     ...
   }
    ↓
4. Consumer logs deletion event
```

## Docker Services

**Updated Services in docker-compose.yml:**

1. **kafka-init** - Creates Kafka topics including CDC topics
2. **kafka-connect-init** - Registers both OutboxMessages and Orders CDC connectors
3. **kafka-connect-orders-init** - Alternative connector initialization (redundancy)

## How to Use

### 1. Start the Infrastructure

```bash
docker-compose --profile scaffold up -d
```

This starts:
- SQL Server (with CDC initialization)
- Kafka
- Kafka Connect (with Debezium connectors)
- Kafka UI (for monitoring)

### 2. Verify CDC is Enabled

```sql
-- Check database CDC status
SELECT is_cdc_enabled FROM sys.databases WHERE name = 'NotificationSystemDemo.Orders';

-- Check table CDC status
SELECT * FROM sys.tables t
INNER JOIN sys.schemas s ON s.schema_id = t.schema_id
WHERE s.name = 'dbo' AND t.name IN ('Orders', 'OutboxMessages');

-- Query actual change tracking tables
SELECT * FROM cdc.dbo_Orders_CT;
SELECT * FROM cdc.dbo_OutboxMessages_CT;
```

### 3. Verify Connectors are Running

```bash
# Check registered connectors
curl http://localhost:8083/connectors

# Check specific connector status
curl http://localhost:8083/connectors/orders-table-cdc/status
curl http://localhost:8083/connectors/orders-outbox-cdc/status

# Example response:
# {
#   "name": "orders-table-cdc",
#   "connector": {...},
#   "tasks": [{"id": 0, "state": "RUNNING", ...}],
#   "type": "source"
# }
```

### 4. Monitor Kafka Topics

Use Kafka UI: http://localhost:8080

Or command line:
```bash
docker exec notificationsystemdemo-kafka kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 \
  --topic notification-system-demo.orders.cdc.dbo.Orders \
  --from-beginning
```

### 5. Trigger Changes and Observe

**Create an Order:**
```bash
curl -X POST http://localhost:5000/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerName": "John Doe",
    "productName": "Widget",
    "quantity": 5,
    "unitPrice": 99.99
  }'
```

**Observe in Application Logs:**
```
CDC Change detected - Operation: c, OrderId: ..., Message: {...}
Order change captured - ID: ..., Customer: John Doe, Product: Widget, Operation: c
```

**Observe in Kafka UI:**
- Navigate to Topics → notification-system-demo.orders.cdc.dbo.Orders
- View messages with operation type and order details

## Advanced Topics

### Extending CDC Consumer

Add custom logic in `HandleCdcChangeAsync`:

```csharp
private async Task HandleCdcChangeAsync(string messageValue, CancellationToken stoppingToken)
{
    var change = JsonSerializer.Deserialize<OrderCdcChange>(messageValue);
    
    switch (change.Operation)
    {
        case "c": // Create
            await _notificationService.SendOrderCreatedAsync(change);
            await _cache.InvalidateOrderAsync(change.OrderId);
            break;
            
        case "u": // Update
            await _analyticsService.RecordOrderUpdateAsync(change);
            break;
            
        case "d": // Delete
            await _auditService.LogOrderDeletionAsync(change);
            break;
    }
}
```

### Restarting Connectors

If you need to reset CDC from the beginning:

```bash
# Delete connector (stops capturing)
curl -X DELETE http://localhost:8083/connectors/orders-table-cdc

# Recreate connector (starts fresh)
curl -X PUT \
  -H "Content-Type: application/json" \
  --data @docker/debezium/orders-cdc-connector.json \
  http://localhost:8083/connectors/orders-table-cdc/config
```

### Handling Backpressure

If CDC messages arrive faster than consumer can process:

```csharp
// In OrdersCdcConsumerBackgroundService
var consumerConfig = new ConsumerConfig
{
    BootstrapServers = kafkaOptions.BootstrapServers,
    GroupId = "notification-system-demo-orders-cdc-consumer",
    MaxPollIntervalMs = 600000,  // 10 minutes for heavy processing
    SessionTimeoutMs = 30000,     // Session timeout
    HeartbeatIntervalMs = 10000   // Heartbeat every 10s
};
```

## Troubleshooting

### Connector not starting

**Check logs:**
```bash
docker logs notificationsystemdemo-kafka-connect
```

**Common issues:**
- SQL Server not accessible: Check connection string in connector config
- CDC not enabled: OrderDatabaseCdcInitializerBackgroundService may not have run
- Schema history topic unavailable: Ensure Kafka is running

### No messages appearing

**Verify table CDC is enabled:**
```sql
SELECT * FROM sys.tables t
INNER JOIN sys.schemas s ON s.schema_id = t.schema_id
INNER JOIN cdc.change_tables ct ON ct.source_object_id = t.object_id
WHERE s.name = 'dbo' AND t.name = 'Orders';
```

**Check LSN (Log Sequence Number):**
```sql
-- Get current LSN (CDC starts from here)
SELECT sys.fn_cdc_get_max_lsn() as max_lsn;

-- Check if changes exist
SELECT * FROM cdc.dbo_Orders_CT WHERE __$operation = 1;  -- 1=Insert
```

### Consumer not receiving messages

**Verify consumer group:**
```bash
docker exec notificationsystemdemo-kafka kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 \
  --group notification-system-demo-orders-cdc-consumer \
  --describe
```

**Check lag:**
```bash
docker exec notificationsystemdemo-kafka kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 \
  --group notification-system-demo-orders-cdc-consumer \
  --reset-offsets --to-earliest --execute
```

## Performance Considerations

1. **CDC Cleanup:** Enable automated cleanup of change tracking tables
   ```sql
   EXEC sys.sp_cdc_cleanup_change_tables;
   ```

2. **Polling Interval:** Adjust in Debezium connector config
   ```json
   "database.poll.interval.ms": 1000,
   "database.history.poll.interval.ms": 1000
   ```

3. **Kafka Batch Size:** Configure consumer batch sizes
   ```csharp
   MaxPollRecords = 500
   FetchMinBytes = 1024 * 10  // 10KB
   FetchMaxWaitMs = 500
   ```

4. **Consumer Processing:** Implement async processing with ThreadPool
   ```csharp
   _ = Task.Run(() => ProcessCdcChangeAsync(change), stoppingToken);
   ```

## Integration with Existing Patterns

This CDC implementation **coexists** with:

- **Manual Outbox** (OutboxMessages table CDC)
- **CAP Framework** (Alternative transactional pattern)
- **Kafka Direct Producer** (Explicit publishing)

Choose based on use case:
- **CDC:** Real-time passive monitoring of all changes
- **Manual Outbox:** Explicit control with outbox pattern reliability
- **CAP:** Framework-managed transactions
- **Direct Kafka:** High-throughput explicit publishing

## Summary

SQL Server CDC with Debezium and Kafka provides:

✅ **Automatic Change Capture** - No application code changes needed  
✅ **Real-time Publishing** - Changes immediately available to consumers  
✅ **Reliable Ordering** - Per-table ordering guaranteed  
✅ **Scalable** - Kafka handles fan-out to multiple consumers  
✅ **Audit Trail** - Complete history of all database changes  
✅ **Integration Ready** - Works alongside existing messaging patterns
