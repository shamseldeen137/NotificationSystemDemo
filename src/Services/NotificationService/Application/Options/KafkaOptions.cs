namespace NotificationSystemDemo.NotificationService.Application.Options;

public sealed class KafkaOptions
{
    public string BootstrapServers { get; set; } = "localhost:9092";

    public string TopicName { get; set; } = "notification-system-demo.kafka.order-created";

    public string GroupId { get; set; } = "notification-system-demo-notificationservice";
}
