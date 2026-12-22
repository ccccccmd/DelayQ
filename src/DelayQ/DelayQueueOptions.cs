using System.Text.Json;
using StackExchange.Redis;

namespace DelayQ;

/// <summary>Settings for one physical queue, captured at registration.</summary>
public sealed class DelayQueueOptions
{
    internal const int DefaultMaxRetries = 3;

    public required string QueueName { get; set; }

    /// <summary>Keep the default for compatibility with existing rdq:queue:* keys.</summary>
    public string KeyPrefix { get; set; } = "rdq";

    /// <summary>Use prefix:{queue}:* for Redis Cluster. Enabling it changes the key space.</summary>
    public bool UseClusterHashTag { get; set; }

    /// <summary>Let StackExchange.Redis cache scripts per server. Disable for EVAL-only ACLs.</summary>
    public bool UseScriptCache { get; set; } = true;

    internal CommandFlags ScriptFlags => UseScriptCache ? CommandFlags.None : CommandFlags.NoScriptCache;

    /// <summary>One group per physical queue. Replicas must share the same group.</summary>
    public string ConsumerGroup { get; set; } = "default-group";

    /// <summary>A readable consumer name. Each worker appends a unique instance suffix.</summary>
    public string ConsumerName { get; set; } = Environment.MachineName;

    /// <summary>Maximum idle delay between scans. Known earlier deadlines shorten this interval.</summary>
    public TimeSpan PollingInterval { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>Idle delay between stream reads. Defaults to PollingInterval.</summary>
    public TimeSpan? ConsumePollingInterval { get; set; }

    public int ScanBatchSize { get; set; } = 200;
    public int ConsumeBatchSize { get; set; } = 10;
    public int EnqueueBatchSize { get; set; } = 200;
    /// <summary>Soft limit for serialized envelopes per enqueue or scan. A larger entry runs alone.</summary>
    public int MaxBatchPayloadBytes { get; set; } = 1024 * 1024;
    public int MaxConcurrency { get; set; } = Environment.ProcessorCount;

    /// <summary>Additional attempts after the first one. Zero sends failures directly to the DLQ.</summary>
    public int MaxRetries { get; set; } = DefaultMaxRetries;
    public TimeSpan RetryBaseDelay { get; set; } = TimeSpan.FromSeconds(5);
    public TimeSpan RetryMaxDelay { get; set; } = TimeSpan.FromDays(1);

    /// <summary>Randomize delays between 50% and 100% of the capped delay.</summary>
    public bool UseRetryJitter { get; set; }

    /// <summary>Optional override taking a one-based retry number and error. Return null to stop retrying.</summary>
    public Func<int, Exception, TimeSpan?>? RetryDelayProvider { get; set; }

    /// <summary>Minimum idle time before an unacknowledged entry may be claimed.</summary>
    public TimeSpan PelClaimAfter { get; set; } = TimeSpan.FromSeconds(60);
    public TimeSpan PelClaimInterval { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Retained for source compatibility. Atomic moves no longer require a lock.</summary>
    public TimeSpan ScanLockExpiry { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>Retained for source compatibility. Unacknowledged entries are never trimmed by length.</summary>
    public int StreamMaxLength { get; set; }

    public JsonSerializerOptions JsonOptions { get; set; } = new(JsonSerializerDefaults.Web);
    public TimeProvider TimeProvider { get; set; } = TimeProvider.System;

    internal DelayQueueOptions Snapshot()
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(QueueName);
        ArgumentException.ThrowIfNullOrWhiteSpace(KeyPrefix);
        ArgumentException.ThrowIfNullOrWhiteSpace(ConsumerGroup);
        ArgumentException.ThrowIfNullOrWhiteSpace(ConsumerName);
        if (UseClusterHashTag && (KeyPrefix.IndexOfAny(['{', '}']) >= 0 || QueueName.IndexOfAny(['{', '}']) >= 0))
            throw new ArgumentException("Cluster queue names and key prefixes cannot contain braces.");

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(ScanBatchSize);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(ConsumeBatchSize);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(EnqueueBatchSize);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxBatchPayloadBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxConcurrency);
        ArgumentOutOfRangeException.ThrowIfNegative(MaxRetries);
        ArgumentOutOfRangeException.ThrowIfLessThan(RetryBaseDelay, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfLessThan(RetryMaxDelay, TimeSpan.Zero);
        CheckInterval(PollingInterval, nameof(PollingInterval));
        if (ConsumePollingInterval is { } interval)
            CheckInterval(interval, nameof(ConsumePollingInterval));
        CheckInterval(PelClaimInterval, nameof(PelClaimInterval));
        CheckInterval(PelClaimAfter, nameof(PelClaimAfter), 3);

        ArgumentNullException.ThrowIfNull(JsonOptions);
        ArgumentNullException.ThrowIfNull(TimeProvider);
        var snapshot = (DelayQueueOptions)MemberwiseClone();
        snapshot.JsonOptions = new JsonSerializerOptions(JsonOptions);
        return snapshot;
    }

    private static void CheckInterval(TimeSpan interval, string name, int minMs = 1)
    {
        if (interval.TotalMilliseconds < minMs || interval.TotalMilliseconds > uint.MaxValue - 1)
            throw new ArgumentOutOfRangeException(name, $"Interval must be between {minMs} and {uint.MaxValue - 1} ms.");
    }

    internal TimeSpan? RetryDelay(int retry, Exception error)
    {
        if (retry > MaxRetries) return null;

        double ticks;
        if (RetryDelayProvider is { } provider)
        {
            var delay = provider(retry, error);
            if (delay is null) return null;
            ArgumentOutOfRangeException.ThrowIfLessThan(delay.Value, TimeSpan.Zero);
            ticks = delay.Value.Ticks;
        }
        else
        {
            ticks = Math.ScaleB(RetryBaseDelay.Ticks, retry - 1);
        }

        ticks = Math.Min(ticks, RetryMaxDelay.Ticks);
        if (UseRetryJitter) ticks *= 0.5 + Random.Shared.NextDouble() * 0.5;
        return ticks >= RetryMaxDelay.Ticks ? RetryMaxDelay : TimeSpan.FromTicks((long)ticks);
    }
}
