namespace NotificationSystemDemo.NotificationService.Application.Options;

public sealed class DebeziumOptions
{
    public string BootstrapServers { get; set; } = "localhost:9092";

    public string TopicName { get; set; } = "notification-system-demo.orders.dbo.OutboxMessages";

    public string GroupId { get; set; } = "notification-system-demo-notificationservice-debezium";
}
