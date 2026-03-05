namespace DelayQ.Internal;

/// <summary>
/// Centralises all Redis key naming logic for a single queue.
/// Format: rdq:{queueName}:{suffix}
/// </summary>
internal sealed class RedisKeyHelper
{
    private readonly string _prefix;

    public RedisKeyHelper(string queueName)
    {
        _prefix = $"rdq:{queueName}";
    }

    /// <summary>ZSet holding (messageId, executeAt_ms) pairs for undue messages.</summary>
    public string DelayZSet => $"{_prefix}:delay";

    /// <summary>Hash storing JSON payloads keyed by messageId.</summary>
    public string PayloadsHash => $"{_prefix}:payloads";

    /// <summary>Redis Stream that holds messages ready for consumption.</summary>
    public string ReadyStream => $"{_prefix}:ready";

    /// <summary>Redis Stream holding permanently failed messages.</summary>
    public string DeadLetterStream => $"{_prefix}:dlq";

    /// <summary>Distributed lock key used to serialise scan worker across replicas.</summary>
    public string ScanLock => $"{_prefix}:scan:lock";
}
