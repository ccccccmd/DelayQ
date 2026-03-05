using System.Text.Json;

namespace DelayQ;

/// <summary>
/// Configuration options for a single delay queue instance.
/// </summary>
public sealed class DelayQueueOptions
{
    /// <summary>
    /// Logical name of this queue. Used to namespace all Redis keys.
    /// Required. Must be unique per queue within the same Redis instance.
    /// Redis key format: <c>rdq:{QueueName}:*</c>
    /// </summary>
    public required string QueueName { get; set; }

    /// <summary>
    /// The Redis consumer group name used to track delivery and ACKs.
    /// Default: "default-group"
    /// </summary>
    public string ConsumerGroup { get; set; } = "default-group";

    /// <summary>
    /// A unique name for this consumer instance within the consumer group.
    /// Default: a combination of machine name and a random suffix, ensuring uniqueness across replicas.
    /// </summary>
    public string ConsumerName { get; set; } = $"{Environment.MachineName}-{Guid.NewGuid():N}";

    /// <summary>
    /// How often <see cref="Internal.ScanWorker"/> checks the ZSet for due messages.
    /// Lower values improve latency but increase Redis load.
    /// Default: 1 second.
    /// </summary>
    public TimeSpan PollingInterval { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Maximum number of messages to move from the delay bucket to the ready stream per scan cycle.
    /// Default: 200.
    /// </summary>
    public int ScanBatchSize { get; set; } = 200;

    /// <summary>
    /// Maximum number of messages the consumer fetches per XREADGROUP call.
    /// Default: 10.
    /// </summary>
    public int ConsumeBatchSize { get; set; } = 10;

    /// <summary>
    /// Maximum degree of parallelism for processing messages within this consumer.
    /// Default: Environment.ProcessorCount.
    /// </summary>
    public int MaxConcurrency { get; set; } = Environment.ProcessorCount;

    /// <summary>
    /// Maximum number of retry attempts before a message is moved to the dead-letter queue.
    /// 0 means no retries (fail immediately to DLQ).
    /// Default: 3.
    /// </summary>
    public int MaxRetries { get; set; } = 3;

    /// <summary>
    /// Base delay for exponential backoff between retries.
    /// Retry N waits: <c>RetryBaseDelay * 2^(N-1)</c>
    /// Default: 5 seconds.
    /// </summary>
    public TimeSpan RetryBaseDelay { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// How long a message can remain in the Pending Entry List (PEL) before another consumer
    /// claims it (handles consumer crashes).
    /// Default: 60 seconds.
    /// </summary>
    public TimeSpan PelClaimAfter { get; set; } = TimeSpan.FromSeconds(60);

    /// <summary>
    /// How often to check for and reclaim stale PEL entries.
    /// Default: 30 seconds.
    /// </summary>
    public TimeSpan PelClaimInterval { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// TTL for the distributed scan lock. Should be greater than <see cref="PollingInterval"/>.
    /// Default: 10 seconds.
    /// </summary>
    public TimeSpan ScanLockExpiry { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Maximum length of the ready stream (MAXLEN ~). Older entries are trimmed automatically.
    /// 0 means no trimming、unlimited.
    /// Default: 10000.
    /// </summary>
    public int StreamMaxLength { get; set; } = 10000;

    /// <summary>
    /// JSON serializer options used to serialize/deserialize message payloads.
    /// Default: camelCase property names.
    /// </summary>
    public JsonSerializerOptions JsonOptions { get; set; } = new(JsonSerializerDefaults.Web);
}
