namespace NotificationSystemDemo.OrderService.Application.Options;

public sealed class OutboxPublisherOptions
{
    public int PollingIntervalSeconds { get; set; } = 5;

    public int BatchSize { get; set; } = 25;

    public int MaxRetryCount { get; set; } = 5;
}
