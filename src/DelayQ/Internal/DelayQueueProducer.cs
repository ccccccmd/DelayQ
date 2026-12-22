using System.Diagnostics;
using System.Text.Json;
using StackExchange.Redis;

namespace DelayQ.Internal;

internal sealed partial class DelayQueueProducer<T> : IDelayQueue<T>, IDelayQueueAdmin<T>
{
    private readonly IDatabase _db;
    private readonly DelayQueueOptions _options;
    private readonly RedisKeyHelper _keys;
    private readonly RedisKey[] _enqueueKeys;

    public DelayQueueProducer(IConnectionMultiplexer redis, DelayQueueOptions options)
    {
        _db = redis.GetDatabase();
        _options = options;
        _keys = new RedisKeyHelper(options);
        _enqueueKeys = [_keys.DelayZSet, _keys.PayloadsHash];
    }

    public Task<string> EnqueueAsync(T message, TimeSpan delay, string? messageId = null, CancellationToken ct = default)
        => EnqueueAsync(message, _options.TimeProvider.GetUtcNow().Add(delay), messageId, ct);

    public async Task<string> EnqueueAsync(T message, DateTimeOffset executeAt, string? messageId = null, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        using var activity = DelayQueueTelemetry.Start("enqueue", ActivityKind.Producer, _options.QueueName);
        var id = messageId ?? Guid.NewGuid().ToString("N");
        ArgumentException.ThrowIfNullOrWhiteSpace(id);
        await SendAsync([id, MessageEnvelope<T>.Score(executeAt), Serialize(id, message, executeAt)]);
        return id;
    }

    public async Task EnqueueBatchAsync(IEnumerable<(T message, TimeSpan delay)> items, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(items);
        ct.ThrowIfCancellationRequested();
        using var activity = DelayQueueTelemetry.Start("enqueue batch", ActivityKind.Producer, _options.QueueName);
        var size = Math.Min(_options.EnqueueBatchSize, 1000);
        var args = new List<RedisValue>(size * 3);
        long bytes = 0;

        async Task FlushAsync()
        {
            ct.ThrowIfCancellationRequested();
            await SendAsync(args.ToArray());
            args.Clear();
            bytes = 0;
        }

        foreach (var (message, delay) in items)
        {
            ct.ThrowIfCancellationRequested();
            var id = Guid.NewGuid().ToString("N");
            var executeAt = _options.TimeProvider.GetUtcNow().Add(delay);
            var json = Serialize(id, message, executeAt);
            if (args.Count > 0 && bytes + json.Length > _options.MaxBatchPayloadBytes)
                await FlushAsync();
            args.Add(id);
            args.Add(MessageEnvelope<T>.Score(executeAt));
            args.Add(json);
            bytes += json.Length;
            if (args.Count == size * 3 || bytes >= _options.MaxBatchPayloadBytes)
                await FlushAsync();
        }

        ct.ThrowIfCancellationRequested();
        if (args.Count > 0) await FlushAsync();
    }

    private async Task SendAsync(RedisValue[] arguments)
    {
        await _db.ScriptEvaluateAsync(LuaScripts.Enqueue, _enqueueKeys, arguments, _options.ScriptFlags);
        DelayQueueTelemetry.Enqueued.Add(arguments.Length / 3, DelayQueueTelemetry.Queue(_options.QueueName));
    }

    public async Task<bool> CancelAsync(string messageId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        ArgumentException.ThrowIfNullOrWhiteSpace(messageId);
        var result = await _db.ScriptEvaluateAsync(LuaScripts.Cancel, new
        {
            delayKey = _keys.DelayZSet,
            payloadsKey = _keys.PayloadsHash,
            id = messageId
        }, _options.ScriptFlags);
        return (int)result == 1;
    }

    public Task<long> GetDelayingCountAsync(CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        return _db.SortedSetLengthAsync(_keys.DelayZSet);
    }

    public async Task<long> GetReadyCountAsync(CancellationToken ct = default)
        => (await ReadGroupCountsAsync(ct)).Ready;

    public Task<long> GetDeadLetterCountAsync(CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        return _db.StreamLengthAsync(_keys.DeadLetterStream);
    }

    private byte[] Serialize(string id, T message, DateTimeOffset executeAt)
        => JsonSerializer.SerializeToUtf8Bytes(new MessageEnvelope<T>
        {
            MessageId = id,
            DeliveryId = Guid.NewGuid().ToString("N"),
            Payload = message,
            EnqueuedAt = _options.TimeProvider.GetUtcNow(),
            ExecuteAt = executeAt.ToUniversalTime(),
            TraceParent = Activity.Current?.Id
        }, _options.JsonOptions);
}
