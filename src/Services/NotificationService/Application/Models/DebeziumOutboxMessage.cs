namespace NotificationSystemDemo.NotificationService.Application.Models;

public sealed class DebeziumOutboxMessage
{
    public Guid Id { get; set; }

    public DateTime OccurredOnUtc { get; set; }

    public string Type { get; set; } = string.Empty;

    public string Payload { get; set; } = string.Empty;

    public int Status { get; set; }

    public int RetryCount { get; set; }

    public DateTime? LastAttemptOnUtc { get; set; }

    public DateTime? ProcessedOnUtc { get; set; }

    public string? LastError { get; set; }
}
