namespace NotificationSystemDemo.Shared.Contracts.Events;

public static class IntegrationEventTopics
{
    public const string ManualOrderCreated = "notification-system-demo.order-created";

    public const string CapOrderCreated = "notification-system-demo.cap.order-created";

    public const string KafkaOrderCreated = "notification-system-demo.kafka.order-created";

    public const string DebeziumOrderOutbox = "notification-system-demo.orders.dbo.OutboxMessages";
}
