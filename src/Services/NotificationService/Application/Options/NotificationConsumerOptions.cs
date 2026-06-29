namespace NotificationSystemDemo.NotificationService.Application.Options;

public sealed class NotificationConsumerOptions
{
    public int PollingIntervalSeconds { get; set; } = 5;

    public int BatchSize { get; set; } = 25;
}
