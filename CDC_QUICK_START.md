# CDC Quick Start Guide

## 🚀 Start Everything

```bash
cd D:\notificationsystemdemo
docker-compose --profile scaffold up -d
```

## ✅ Verify Setup

### Check CDC Enabled

```bash
docker exec -it notificationsystemdemo-sqlserver /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P Str0ng!Passw0rd123

# Run these queries:
SELECT is_cdc_enabled FROM sys.databases WHERE name = 'NotificationSystemDemo.Orders';
SELECT * FROM sys.tables t INNER JOIN cdc.change_tables ct ON ct.source_object_id = t.object_id WHERE t.name IN ('Orders', 'OutboxMessages');
GO
EXIT
```

### Check Connectors

```bash
curl http://localhost:8083/connectors
curl http://localhost:8083/connectors/orders-table-cdc/status
```

### Check Kafka Topics

```bash
docker exec notificationsystemdemo-kafka kafka-topics.sh --bootstrap-server kafka:9092 --list
```

## 📝 Test CDC

### 1. Create an Order

```bash
curl -X POST http://localhost:5000/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerName": "Test User",
    "productName": "Test Product",
    "quantity": 5,
    "unitPrice": 99.99
  }'
```

### 2. Check Logs

```bash
docker logs notificationsystemdemo-orderservice | grep "CDC Change"
```

### 3. View in Kafka UI

Open: **http://localhost:8080**
- Topics → notification-system-demo.orders.cdc.dbo.Orders
- View live messages

### 4. View Raw Messages

```bash
docker exec notificationsystemdemo-kafka kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 \
  --topic notification-system-demo.orders.cdc.dbo.Orders \
  --from-beginning \
  --max-messages 5
```

## 🔍 Monitor Everything

### SQL Server
- Connection: localhost:1433
- User: sa
- Password: Str0ng!Passw0rd123

### Kafka UI
- URL: http://localhost:8080

### Kafka Connect
```bash
# Check status
curl http://localhost:8083/connectors

# Get connector status
curl http://localhost:8083/connectors/orders-table-cdc/status

# Get connector config
curl http://localhost:8083/connectors/orders-table-cdc/config
```

## 📊 Data Flow

```
Order Created
    ↓
SQL Server (Orders table)
    ↓
CDC Change Table (cdc.dbo_Orders_CT)
    ↓
Debezium Connector (polls CDC)
    ↓
Kafka Topic (notification-system-demo.orders.cdc.dbo.Orders)
    ↓
OrdersCdcConsumerBackgroundService (subscribes and logs)
    ↓
Application Logs show: "CDC Change detected - Operation: c, OrderId: ..."
```

## 🛠️ Common Commands

### Stop Everything
```bash
docker-compose --profile scaffold down
```

### View OrderService Logs
```bash
docker logs notificationsystemdemo-orderservice -f
```

### View Kafka Connect Logs
```bash
docker logs notificationsystemdemo-kafka-connect -f
```

### Reset Connector
```bash
# Delete
curl -X DELETE http://localhost:8083/connectors/orders-table-cdc

# Recreate
curl -X PUT \
  -H "Content-Type: application/json" \
  --data @docker/debezium/orders-cdc-connector.json \
  http://localhost:8083/connectors/orders-table-cdc/config
```

### View All Kafka Topics
```bash
docker exec notificationsystemdemo-kafka kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --list
```

### Delete Kafka Topic
```bash
docker exec notificationsystemdemo-kafka kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --delete --topic notification-system-demo.orders.cdc.dbo.Orders
```

## 📋 CDC Message Operations

| Op | Meaning | When |
|----|---------|------|
| `c` | Create | New order inserted |
| `u` | Update | Order modified |
| `d` | Delete | Order deleted |
| `r` | Read | Snapshot during initial capture |

## 📂 Key Files

| File | Purpose |
|------|---------|
| `docker/debezium/orders-cdc-connector.json` | Debezium connector config |
| `src/Services/OrderService/Application/BackgroundServices/OrderDatabaseCdcInitializerBackgroundService.cs` | CDC enablement on startup |
| `src/Services/OrderService/Application/BackgroundServices/OrdersCdcConsumerBackgroundService.cs` | Consumes CDC messages |
| `docker-compose.yml` | Defines all services |

## 📖 Documentation

- **Detailed Guide:** `CDC_IMPLEMENTATION.md`
- **Implementation Summary:** `CDC_IMPLEMENTATION_SUMMARY.md`

## ⚡ Next Steps

1. Extend `OrdersCdcConsumerBackgroundService` with custom business logic
2. Add alerting when specific operations occur
3. Integrate with analytics or audit systems
4. Stream CDC changes to other services

---

**CDC Status:** ✅ Ready for use
