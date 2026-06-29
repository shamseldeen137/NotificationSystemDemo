namespace NotificationSystemDemo.OrderService.Application.Options;

/// <summary>
/// Kafka configuration including CDC consumer optimization settings
/// </summary>
public sealed class KafkaOptions
{
    public string BootstrapServers { get; set; } = "localhost:9092";

    public string TopicName { get; set; } = "notification-system-demo.kafka.order-created";

    public string ClientId { get; set; } = "notification-system-demo-orderservice";
}

/// <summary>
/// CDC Consumer optimization options for high-traffic scenarios
/// </summary>
public sealed class CdcConsumerOptions
{
    /// <summary>
    /// Number of messages to fetch in a single batch (default: 100)
    /// Higher values = better throughput but more memory
    /// </summary>
    public int BatchSize { get; set; } = 100;

    /// <summary>
    /// Maximum concurrent tasks processing messages simultaneously (default: 10)
    /// Controls parallelism: throughput = BatchSize × MaxConcurrentTasks
    /// Higher values = better throughput but more CPU/memory
    /// </summary>
    public int MaxConcurrentTasks { get; set; } = 10;

    /// <summary>
    /// Kafka consumer MaxPollRecords (default: 500)
    /// Prefetch size from broker
    /// Trade-off: Memory vs. latency
    /// </summary>
    public int MaxPollRecords { get; set; } = 500;

    /// <summary>
    /// Minimum bytes required to fetch from broker (default: 10KB)
    /// Lower = more frequent polls (lower latency)
    /// Higher = fewer polls (better throughput)
    /// </summary>
    public int FetchMinBytes { get; set; } = 1024 * 10;

    /// <summary>
    /// Maximum wait time for fetch (default: 500ms)
    /// If less than FetchMinBytes available, wait this long before returning
    /// </summary>
    public int FetchMaxWaitMs { get; set; } = 500;

    /// <summary>
    /// Maximum retry attempts for failed messages (default: 3)
    /// After this many retries, message goes to DLQ
    /// </summary>
    public int MaxRetries { get; set; } = 3;

    /// <summary>
    /// Dead Letter Topic suffix (default: ".dlq")
    /// Failed messages go to: {topic}.dlq
    /// </summary>
    public string DeadLetterTopicSuffix { get; set; } = ".dlq";

    /// <summary>
    /// Inbox cleanup interval in minutes (default: 1440 = 1 day)
    /// Processed messages in Inbox are deleted after this time
    /// </summary>
    public int InboxCleanupIntervalMinutes { get; set; } = 1440;

    /// <summary>
    /// Enable idempotency checking via Inbox pattern (default: true)
    /// Prevents duplicate processing on consumer rebalance
    /// Trade-off: DB overhead vs. data integrity
    /// </summary>
    public bool EnableIdempotency { get; set; } = true;

    /// <summary>
    /// Enable Dead Letter Queue routing (default: true)
    /// Failed messages are sent to DLQ instead of being dropped
    /// Trade-off: Storage overhead vs. message loss prevention
    /// </summary>
    public bool EnableDLQ { get; set; } = true;

    /// <summary>
    /// Enable eventual consistency mode (default: false)
    /// When true, out-of-order processing is acceptable
    /// Set to true for high-throughput scenarios where ordering is not critical
    /// Trade-off: Simpler logic vs. ordering guarantees
    /// </summary>
    public bool EnableEventualConsistency { get; set; } = false;

    /// <summary>
    /// Number of partitions to create for CDC topic (default: 10)
    /// More partitions = better horizontal scaling
    /// Trade-off: Operational complexity vs. throughput
    /// </summary>
    public int PartitionCount { get; set; } = 10;

    /// <summary>
    /// Session timeout in milliseconds (default: 30000 = 30 seconds)
    /// If consumer doesn't send heartbeat in this time, it's removed from group
    /// Affects rebalancing frequency
    /// </summary>
    public int SessionTimeoutMs { get; set; } = 30000;

    /// <summary>
    /// Heartbeat interval in milliseconds (default: 10000 = 10 seconds)
    /// How often to send heartbeat to broker
    /// Should be 1/3 of SessionTimeoutMs
    /// </summary>
    public int HeartbeatIntervalMs { get; set; } = 10000;
}
