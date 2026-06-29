namespace NotificationSystemDemo.OrderService.Infrastructure.Outbox;

/// <summary>
/// Inbox pattern entity for CDC message deduplication
/// Tracks all processed CDC messages to prevent duplicate processing
/// Implements the Inbox pattern for guaranteed idempotency
/// </summary>
public sealed class CdcMessageInbox
{
    private CdcMessageInbox()
    {
    }

    /// <summary>
    /// Unique identifier: Kafka message key + offset
    /// Format: "{topic}_{partition}_{offset}"
    /// </summary>
    public string MessageId { get; private set; } = string.Empty;

    /// <summary>
    /// Original message from CDC (stored for replay if needed)
    /// </summary>
    public string Payload { get; private set; } = string.Empty;

    /// <summary>
    /// Topic where message originated
    /// </summary>
    public string Topic { get; private set; } = string.Empty;

    /// <summary>
    /// Partition within the topic
    /// </summary>
    public int Partition { get; private set; }

    /// <summary>
    /// Message offset in partition
    /// </summary>
    public long Offset { get; private set; }

    /// <summary>
    /// Operation type from CDC message: 'c' (create), 'u' (update), 'd' (delete), 'r' (read)
    /// </summary>
    public char OperationType { get; private set; }

    /// <summary>
    /// Entity ID being modified (e.g., Order ID)
    /// Used for querying processed entities
    /// </summary>
    public string? EntityId { get; private set; }

    /// <summary>
    /// When message was received and processed
    /// </summary>
    public DateTime ProcessedAtUtc { get; private set; }

    /// <summary>
    /// Processing status: 'P' (pending), 'S' (success), 'F' (failed)
    /// </summary>
    public char Status { get; private set; }

    /// <summary>
    /// Number of retry attempts
    /// </summary>
    public int RetryCount { get; private set; }

    /// <summary>
    /// Error message if processing failed
    /// </summary>
    public string? ErrorMessage { get; private set; }

    /// <summary>
    /// When the entry can be safely deleted (cleanup purposes)
    /// </summary>
    public DateTime? ExpiresAtUtc { get; private set; }

    /// <summary>
    /// Create a new Inbox entry for a CDC message
    /// </summary>
    /// <param name="messageId">Unique message identifier</param>
    /// <param name="payload">Original message payload</param>
    /// <param name="topic">Topic name</param>
    /// <param name="partition">Partition number</param>
    /// <param name="offset">Message offset</param>
    /// <param name="operationType">CDC operation type</param>
    /// <param name="entityId">Entity identifier</param>
    /// <param name="expiresInMinutes">When entry expires (for cleanup)</param>
    public static CdcMessageInbox Create(
        string messageId,
        string payload,
        string topic,
        int partition,
        long offset,
        char operationType,
        string? entityId = null,
        int expiresInMinutes = 1440)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(messageId);
        ArgumentException.ThrowIfNullOrWhiteSpace(payload);
        ArgumentException.ThrowIfNullOrWhiteSpace(topic);

        return new CdcMessageInbox
        {
            MessageId = messageId,
            Payload = payload,
            Topic = topic,
            Partition = partition,
            Offset = offset,
            OperationType = operationType,
            EntityId = entityId,
            ProcessedAtUtc = DateTime.UtcNow,
            Status = 'P', // Pending
            RetryCount = 0,
            ExpiresAtUtc = DateTime.UtcNow.AddMinutes(expiresInMinutes)
        };
    }

    /// <summary>
    /// Mark as successfully processed
    /// </summary>
    public void MarkSuccess()
    {
        Status = 'S'; // Success
        ErrorMessage = null;
    }

    /// <summary>
    /// Mark as failed with error details
    /// </summary>
    public void MarkFailed(string error)
    {
        Status = 'F'; // Failed
        ErrorMessage = error;
        RetryCount++;
    }

    /// <summary>
    /// Check if message has already been processed
    /// </summary>
    public bool IsProcessed => Status == 'S';

    /// <summary>
    /// Check if message processing has failed
    /// </summary>
    public bool HasFailed => Status == 'F';

    /// <summary>
    /// Check if message has expired and can be cleaned up
    /// </summary>
    public bool IsExpired => ExpiresAtUtc.HasValue && DateTime.UtcNow > ExpiresAtUtc.Value;
}
