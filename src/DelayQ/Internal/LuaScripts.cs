namespace DelayQ.Internal;

/// <summary>
/// All Lua scripts used by DelayQ. Uses StackExchange.Redis named @param syntax:
/// - RedisKey-typed params → KEYS array in Redis
/// - All other params → ARGV array in Redis
/// </summary>
internal static class LuaScripts
{
    /// <summary>
    /// Atomically fetches up to N due messages from the ZSet and removes them.
    /// @delayKey  (RedisKey) = the delay ZSet
    /// @nowMs     (long)     = current Unix ms timestamp (upper score bound)
    /// @batchSize (int)      = max number of results
    /// Returns: array of message IDs
    /// </summary>
    public const string FetchDueMessages = """
        local ids = redis.call('ZRANGEBYSCORE', @delayKey, '-inf', @nowMs, 'LIMIT', 0, @batchSize)
        if #ids == 0 then return {} end
        redis.call('ZREM', @delayKey, unpack(ids))
        return ids
        """;

    /// <summary>
    /// Atomically cancels a message: removes from ZSet AND deletes its payload.
    /// @delayKey    (RedisKey) = the delay ZSet
    /// @payloadsKey (RedisKey) = the payloads Hash
    /// @msgId       (string)   = message ID
    /// Returns: 1 if cancelled, 0 if not found
    /// </summary>
    public const string CancelMessage = """
        local removed = redis.call('ZREM', @delayKey, @msgId)
        if removed == 1 then
            redis.call('HDEL', @payloadsKey, @msgId)
            return 1
        end
        return 0
        """;

    /// <summary>
    /// Enqueues a message: stores payload in Hash and adds ID to ZSet.
    /// Upsert semantics: if ID already exists, score (schedule time) is updated.
    /// @delayKey    (RedisKey) = the delay ZSet
    /// @payloadsKey (RedisKey) = the payloads Hash
    /// @msgId       (string)   = message ID
    /// @score       (long)     = Unix ms timestamp to execute at
    /// @json        (string)   = serialized JSON payload
    /// Returns: 1
    /// </summary>
    public const string EnqueueMessage = """
        redis.call('HSET', @payloadsKey, @msgId, @json)
        redis.call('ZADD', @delayKey, @score, @msgId)
        return 1
        """;
}
