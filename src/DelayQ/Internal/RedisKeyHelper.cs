using StackExchange.Redis;

namespace DelayQ.Internal;

/// <summary>All keys passed to the same script must share a hash slot in Redis Cluster.</summary>
internal sealed class RedisKeyHelper
{
    public RedisKeyHelper(DelayQueueOptions options)
    {
        var name = options.UseClusterHashTag ? $"{{{options.QueueName}}}" : options.QueueName;
        var prefix = $"{options.KeyPrefix}:{name}";
        DelayZSet = $"{prefix}:delay";
        PayloadsHash = $"{prefix}:payloads";
        InFlightHash = $"{prefix}:inflight";
        ReadyStream = $"{prefix}:ready";
        DeadLetterStream = $"{prefix}:dlq";
    }

    public RedisKey DelayZSet { get; }
    public RedisKey PayloadsHash { get; }
    public RedisKey InFlightHash { get; }
    public RedisKey ReadyStream { get; }
    public RedisKey DeadLetterStream { get; }
}
