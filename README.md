# NotificationSystemDemo

Educational .NET 9 microservices solution for order and notification processing using Clean Architecture, CQRS, EF Core, SQL Server, Serilog, FluentValidation, Docker Compose, RabbitMQ, Kafka, Manual Outbox, and CAP.

## Scope

The solution contains two coexisting messaging implementations:

- Manual Outbox for the original order-to-notification path
- CAP for an alternate transactional event publishing path
- Kafka for a direct producer-consumer path with its own topic and consumer group

All implementations are intentionally kept side by side for comparison.

## Solution Layout

```text
NotificationSystemDemo/
|-- NotificationSystemDemo.slnx
|-- README.md
|-- docker-compose.yml
`-- src/
    |-- BuildingBlocks/
    |   `-- BuildingBlocks.csproj
    |-- Shared.Contracts/
    |   `-- Shared.Contracts.csproj
    `-- Services/
        |-- OrderService/
        |   |-- OrderService.csproj
        |   |-- Application/
        |   |   |-- Behaviors/
        |   |   |-- CQRS/
        |   |   |   |-- Commands/
        |   |   |   `-- Queries/
        |   |   `-- Validation/
        |   |-- Domain/
        |   |   |-- Entities/
        |   |   `-- Events/
        |   |-- Infrastructure/
        |   |   |-- Logging/
        |   |   `-- Persistence/
        |   `-- Presentation/
        `-- NotificationService/
            |-- NotificationService.csproj
            |-- Application/
            |   |-- Behaviors/
            |   |-- CQRS/
            |   |   |-- Commands/
            |   |   `-- Queries/
            |   `-- Validation/
            |-- Domain/
            |   |-- Entities/
            |   `-- Events/
            |-- Infrastructure/
            |   |-- Logging/
            |   `-- Persistence/
            `-- Presentation/
```

## Architecture

```mermaid
flowchart LR
    Client[API Clients] --> OS[OrderService]
    Client --> NS[NotificationService]
    OS --> BB[BuildingBlocks]
    NS --> BB
    OS --> SC[Shared.Contracts]
    NS --> SC
    OS --> DB[(SQL Server)]
    NS --> DB
    OS -. events .-> NS
    OS -. Kafka .-> K[Kafka]
    K -. consume .-> NS
```

## Design Intent

- Clean Architecture boundaries are enforced by project placement.
- CQRS and MediatR are intended for the application layer.
- EF Core and SQL Server are intended for persistence.
- Serilog is intended for structured logging.
- FluentValidation is intended for input validation.
- Docker Compose is intended to stand up the infrastructure layer.
- RabbitMQ is used by the manual outbox implementation.
- Kafka is used by the direct producer-consumer implementation.

## Messaging Options

### Manual Outbox

- OrderService writes the order and an outbox record in the same database transaction.
- A background worker publishes pending outbox messages to RabbitMQ.
- NotificationService consumes RabbitMQ messages and stores notifications in its own database.

### CAP

- OrderService publishes an `OrderCreated` event through CAP using its own transactional storage.
- NotificationService subscribes to a CAP topic and stores notifications in its own database.
- CAP manages message persistence, retry, and dispatch infrastructure for the alternate flow.

### Kafka

- OrderService publishes an `OrderCreated` event directly to a Kafka topic.
- NotificationService consumes the Kafka topic with a `BackgroundService` and stores notifications in its own database.
- Kafka is modeled as a separate transport path with its own bootstrap server, topic, and consumer group.

## Manual Outbox vs CAP

| Aspect | Manual Outbox | CAP | Kafka |
|---|---|---|---|
| Control | Full control over tables, status flow, retries, and publisher behavior | Convention-driven with less custom plumbing | Low-level broker control with explicit producer and consumer code |
| Complexity | More code to build and maintain | Less code in the application layer | Moderate; producer and consumer code are straightforward but operational details are manual |
| Reliability | Strong, because write and outbox are atomic | Strong, because CAP owns the transactional message store | Depends on your application design; direct producer paths need extra care for atomicity |
| Flexibility | Very high | High, but constrained by CAP abstractions | High for streaming and event distribution patterns |
| Observability | Easy to model exactly what you need | CAP provides built-in operational model and dashboard support | Kafka tools are strong, but you assemble more of the application-side observability yourself |
| Best fit | Domain-centric services that need exact control | Teams that want framework-managed transactional messaging | High-throughput event streaming and decoupled consumers |

Recommendation:

- Use Manual Outbox when you want explicit control and predictable domain-level behavior.
- Use CAP when you want faster delivery and are comfortable adopting CAP’s conventions.
- Use Kafka when you want a broker that scales well for event streaming and consumer fan-out.

## Kafka vs RabbitMQ

| Aspect | RabbitMQ | Kafka |
|---|---|---|
| Core model | Message broker and queueing system | Distributed event log and streaming platform |
| Best fit | Command-style messaging, work queues, routing, and RPC-style patterns | Event streaming, replay, fan-out, and high-throughput consumption |
| Ordering | Per-queue ordering is simpler to reason about | Ordering is per partition and depends on keying strategy |
| Replay | Limited by queue retention and ack semantics | Native replay from retained offsets |
| Operational model | Easier to reason about for classic queue workflows | Stronger for stream processing, but requires partition and consumer-group planning |
| Trade-off | Simpler for task distribution and broker-based workflows | Better for durable event streams, but more design work up front |

Recommendation:

- Use RabbitMQ when you want straightforward queue-based messaging and flexible routing.
- Use Kafka when you want durable event streams, replay, and scalable consumer groups.

## Next Step

The solution now includes all three implementations. Switch between them at the endpoint/topic level as needed.
