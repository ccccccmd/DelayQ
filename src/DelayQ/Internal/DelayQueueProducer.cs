using System.Text.Json;
using StackExchange.Redis;

namespace DelayQ.Internal;

/// <summary>
/// Implements <see cref="IDelayQueue{T}"/> — the producer side.
/// Thread-safe; a single instance can be shared across threads.
/// Lua scripts are resolved lazily from <see cref="LuaScriptHolder"/> after the
/// hosted service has loaded them.
/// </summary>
internal sealed class DelayQueueProducer<T> : IDelayQueue<T>
{
    private readonly IConnectionMultiplexer _redis;
    private readonly DelayQueueOptions _options;
    private readonly RedisKeyHelper _keys;

    // Lazy so producer can be registered in DI before the hosted service starts
    private LoadedLuaScript EnqueueScript => LuaScriptHolder.Get(_options.QueueName).Enqueue;
    private LoadedLuaScript CancelScript => LuaScriptHolder.Get(_options.QueueName).Cancel;

    public DelayQueueProducer(IConnectionMultiplexer redis, DelayQueueOptions options)
    {
        _redis = redis;
        _options = options;
        _keys = new RedisKeyHelper(options.QueueName);
    }

    public Task<string> EnqueueAsync(T message, TimeSpan delay, string? messageId = null, CancellationToken ct = default)
        => EnqueueAsync(message, DateTimeOffset.UtcNow.Add(delay), messageId, ct);

    public async Task<string> EnqueueAsync(T message, DateTimeOffset executeAt, string? messageId = null, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();

        var id = messageId ?? Guid.NewGuid().ToString("N");
        var score = executeAt.ToUnixTimeMilliseconds();
        var json = BuildPayloadJson(id, message, executeAt);

        var db = _redis.GetDatabase();
        await EnqueueScript.EvaluateAsync(db, new
        {
            delayKey = (RedisKey)_keys.DelayZSet,
            payloadsKey = (RedisKey)_keys.PayloadsHash,
            msgId = id,
            score,
            json
        });

        return id;
    }

    public async Task EnqueueBatchAsync(IEnumerable<(T message, TimeSpan delay)> items, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();

        var db = _redis.GetDatabase();
        var batch = db.CreateBatch();
        var tasks = new List<Task>();

        foreach (var (message, delay) in items)
        {
            var id = Guid.NewGuid().ToString("N");
            var executeAt = DateTimeOffset.UtcNow.Add(delay);
            var score = executeAt.ToUnixTimeMilliseconds();
            var json = BuildPayloadJson(id, message, executeAt);

            tasks.Add(EnqueueScript.EvaluateAsync(batch, new
            {
                delayKey = (RedisKey)_keys.DelayZSet,
                payloadsKey = (RedisKey)_keys.PayloadsHash,
                msgId = id,
                score,
                json
            }));
        }

        batch.Execute();
        await Task.WhenAll(tasks);
    }

    public async Task<bool> CancelAsync(string messageId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var db = _redis.GetDatabase();
        var result = await CancelScript.EvaluateAsync(db, new
        {
            delayKey = (RedisKey)_keys.DelayZSet,
            payloadsKey = (RedisKey)_keys.PayloadsHash,
            msgId = messageId
        });
        return (int)result == 1;
    }

    public async Task<long> GetDelayingCountAsync(CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        return await _redis.GetDatabase().SortedSetLengthAsync(_keys.DelayZSet);
    }

    public async Task<long> GetReadyCountAsync(CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        try
        {
            var info = await _redis.GetDatabase().StreamInfoAsync(_keys.ReadyStream);
            return info.Length;
        }
        catch (RedisException)
        {
            return 0;
        }
    }

    public async Task<long> GetDeadLetterCountAsync(CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        try
        {
            var info = await _redis.GetDatabase().StreamInfoAsync(_keys.DeadLetterStream);
            return info.Length;
        }
        catch (RedisException)
        {
            return 0;
        }
    }

    // -----------------------------------------------------------------
    // Internal helpers
    // -----------------------------------------------------------------

    private string BuildPayloadJson(string messageId, T message, DateTimeOffset executeAt)
    {
        var envelope = new MessageEnvelope<T>
        {
            MessageId = messageId,
            Payload = message,
            EnqueuedAt = DateTimeOffset.UtcNow,
            ExecuteAt = executeAt,
            RetryCount = 0
        };
        return JsonSerializer.Serialize(envelope, _options.JsonOptions);
    }
}
