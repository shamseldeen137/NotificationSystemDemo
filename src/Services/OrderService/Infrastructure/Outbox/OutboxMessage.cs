namespace NotificationSystemDemo.OrderService.Infrastructure.Outbox;

public enum OutboxMessageStatus
{
    Pending = 0,
    Processed = 1,
    Failed = 2
}

public sealed class OutboxMessage
{
    private OutboxMessage()
    {
    }

    public Guid Id { get; private set; }

    public DateTime OccurredOnUtc { get; private set; }

    public string Type { get; private set; } = string.Empty;

    public string Payload { get; private set; } = string.Empty;

    public OutboxMessageStatus Status { get; private set; }

    public int RetryCount { get; private set; }

    public DateTime? LastAttemptOnUtc { get; private set; }

    public DateTime? ProcessedOnUtc { get; private set; }

    public string? LastError { get; private set; }

    public static OutboxMessage Create(string type, string payload, DateTime occurredOnUtc)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(type);
        ArgumentException.ThrowIfNullOrWhiteSpace(payload);

        return new OutboxMessage
        {
            Id = Guid.NewGuid(),
            Type = type,
            Payload = payload,
            OccurredOnUtc = occurredOnUtc,
            Status = OutboxMessageStatus.Pending,
            RetryCount = 0
        };
    }

    public void MarkProcessed(DateTime processedOnUtc)
    {
        Status = OutboxMessageStatus.Processed;
        ProcessedOnUtc = processedOnUtc;
        LastAttemptOnUtc = processedOnUtc;
        LastError = null;
    }

    public void MarkRetryAttempt(string error, DateTime attemptedOnUtc)
    {
        RetryCount++;
        LastAttemptOnUtc = attemptedOnUtc;
        LastError = error;
        Status = OutboxMessageStatus.Failed;
    }

    public void MarkFailedFinal(string error, DateTime failedOnUtc)
    {
        RetryCount++;
        LastAttemptOnUtc = failedOnUtc;
        LastError = error;
        Status = OutboxMessageStatus.Failed;
    }
}
