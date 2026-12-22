using System.Collections.Concurrent;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;

namespace DelayQ.Internal;

/// <summary>Reads new and abandoned entries under the same concurrency limit.</summary>
internal sealed partial class ConsumerWorker<T> : IDisposable
{
    private readonly IDatabase _db;
    private readonly DelayQueueOptions _options;
    private readonly RedisKeyHelper _keys;
    private readonly IDelayMessageHandler<T> _handler;
    private readonly ILogger _logger;
    private readonly Channel<Delivery> _channel;
    private readonly Channel<bool> _wake = Channel.CreateBounded<bool>(1);
    private readonly SemaphoreSlim _slots;
    private readonly ConcurrentDictionary<RedisValue, Delivery> _active = new();
    private RedisValue _cursor = "-";
    private RedisValue _pageEnd;
    private readonly Queue<RedisValue> _candidates = new();
    private bool _preferNew;
    private long? _lastClaimScan;

    public string Name { get; private set; }

    private sealed record Delivery(StreamEntry Entry, long Count, string Consumer, long RequestedAt)
    {
        public CancellationTokenSource LeaseLost { get; } = new();
        public Task Cancellation { get; set; } = Task.CompletedTask;

        public void ThrowIfStopped(CancellationToken stopping)
        {
            // A different handler's callback can delay propagation to a linked token.
            stopping.ThrowIfCancellationRequested();
            LeaseLost.Token.ThrowIfCancellationRequested();
        }
    }

    public ConsumerWorker(IDatabase db, DelayQueueOptions options, RedisKeyHelper keys,
        IDelayMessageHandler<T> handler, ILogger logger)
    {
        _db = db;
        _options = options;
        _keys = keys;
        _handler = handler;
        _logger = logger;
        Name = $"{options.ConsumerName}-{Guid.NewGuid():N}";
        _slots = new SemaphoreSlim(options.MaxConcurrency, options.MaxConcurrency);
        // Independent claims can complete concurrently. Each one starts renewal immediately.
        _channel = Channel.CreateBounded<Delivery>(options.MaxConcurrency);
    }

    public void Dispose()
    {
        foreach (var delivery in _active.Values) delivery.LeaseLost.Dispose();
        _slots.Dispose();
    }

    public Task EnsureGroupAsync() => _db.ScriptEvaluateAsync(LuaScripts.EnsureGroup, new
    {
        readyKey = _keys.ReadyStream,
        group = _options.ConsumerGroup
    }, _options.ScriptFlags);

    // One notification is enough. Polling still covers messages moved by other replicas.
    public void NotifyReady() => _wake.Writer.TryWrite(true);

    // Redis measures idle time independently of the application wall clock.
    private TimeSpan UntilClaimScan() => _lastClaimScan is { } timestamp
        ? _options.PelClaimInterval - _options.TimeProvider.GetElapsedTime(timestamp)
        : TimeSpan.Zero;

    public async Task ReadOnceAsync(CancellationToken ct)
    {
        // Only this reader acquires slots. Don't start the Redis idle clock on buffered work.
        await _slots.WaitAsync(ct);
        _slots.Release();
        var capacity = Math.Min(_slots.CurrentCount, _options.ConsumeBatchSize);
        try
        {
            var triedNew = _preferNew;
            _preferNew = false;
            if (triedNew && await ReadNewAsync(capacity, ct)) return;
            if (UntilClaimScan() <= TimeSpan.Zero)
            {
                capacity -= await ClaimPageAsync(capacity, ct);
                if (capacity == 0)
                {
                    // Give new work a turn even during a long recovery with only one slot.
                    _preferNew = true;
                    return;
                }
            }

            if (!triedNew && await ReadNewAsync(capacity, ct)) return;

            var wait = _options.ConsumePollingInterval ?? _options.PollingInterval;
            var untilClaim = UntilClaimScan();
            if (untilClaim > TimeSpan.Zero)
            {
                using var timer = _options.TimeProvider.CreateTimer(
                    static s => ((ChannelWriter<bool>)s!).TryWrite(true), _wake.Writer,
                    wait < untilClaim ? wait : untilClaim, Timeout.InfiniteTimeSpan);
                await _wake.Reader.ReadAsync(ct);
            }
        }
        catch (RedisServerException ex) when (ex.Message.Contains("NOGROUP", StringComparison.Ordinal))
        {
            await EnsureGroupAsync();
            Name = $"{_options.ConsumerName}-{Guid.NewGuid():N}";
            _cursor = "-";
            _candidates.Clear();
            _lastClaimScan = null;
        }
    }

    private async Task<bool> ReadNewAsync(int capacity, CancellationToken ct)
    {
        // A group recreated between two reads resets the delivery count to one. A separate
        // reader identity ensures an older, still active handler cannot confirm the new entry.
        var reader = Name + "-read";
        var entries = await _db.StreamReadGroupAsync(_keys.ReadyStream, _options.ConsumerGroup,
            reader, StreamPosition.NewMessages, count: capacity, noAck: false);
        if (entries.Length == 0) return false;
        await AcceptReadAsync(entries, reader, ct);
        return true;
    }

    private async Task AcceptReadAsync(StreamEntry[] entries, string reader, CancellationToken ct)
    {
        const int limit = 64;
        var batch = new List<StreamEntry>(Math.Min(limit, entries.Length));
        var offset = 0;
        while (offset < entries.Length)
        {
            ct.ThrowIfCancellationRequested();
            batch.Clear();
            long bytes = 0;
            while (offset < entries.Length && batch.Count < limit)
            {
                var entry = entries[offset];
                bytes += entry["payload"].Length();
                if (batch.Count > 0 && bytes > _options.MaxBatchPayloadBytes) break;
                offset++;
                if (!_active.ContainsKey(entry.Id)) batch.Add(entry);
            }
            if (batch.Count == 0) continue;

            var requestedAt = _options.TimeProvider.GetTimestamp();
            var accepted = (RedisValue[])(await _db.ScriptEvaluateAsync(LuaScripts.AcceptRead, new
            {
                readyKey = _keys.ReadyStream,
                inFlightKey = _keys.InFlightHash,
                payloadsKey = _keys.PayloadsHash,
                group = _options.ConsumerGroup,
                reader,
                consumer = Name,
                ids = string.Join(',', batch.Select(e => e.Id.ToString()))
            }, _options.ScriptFlags))!;

            // An entry may have been claimed or removed since the group read.
            var selected = accepted.Length == batch.Count ? null : accepted.ToHashSet();
            foreach (var entry in batch)
                if (selected is null || selected.Contains(entry.Id))
                    await DispatchAsync(new Delivery(entry, 1, Name, requestedAt), ct);
        }
    }

    private async Task DispatchAsync(Delivery delivery, CancellationToken ct)
    {
        if (!_active.TryAdd(delivery.Entry.Id, delivery))
        {
            delivery.LeaseLost.Dispose();
            return;
        }
        await _slots.WaitAsync(ct);
        await _channel.Writer.WriteAsync(delivery, ct);
    }

    private async Task<int> ClaimPageAsync(int capacity, CancellationToken ct)
    {
        if (_candidates.Count == 0 && _cursor == "-")
        {
            // A fixed end prevents a growing PEL from starving entries seen early in this pass.
            var summary = await _db.StreamPendingAsync(_keys.ReadyStream, _options.ConsumerGroup);
            if (summary.PendingMessageCount == 0)
            {
                _lastClaimScan = _options.TimeProvider.GetTimestamp();
                return 0;
            }
            _pageEnd = summary.HighestPendingMessageId;
        }

        var minIdle = (long)_options.PelClaimAfter.TotalMilliseconds;
        if (_candidates.Count == 0)
        {
            var pageSize = Math.Min(_options.ConsumeBatchSize, 1000);
            // Redis 5/6.0 use inclusive bounds. The old cursor might have been ACKed between pages.
            var page = await _db.StreamPendingMessagesAsync(_keys.ReadyStream, _options.ConsumerGroup,
                pageSize + 1, RedisValue.Null, _cursor, _pageEnd);
            foreach (var item in page)
                if (item.MessageId != _cursor && item.IdleTimeInMilliseconds >= minIdle)
                    _candidates.Enqueue(item.MessageId);
            _cursor = page.Length < pageSize + 1 || page[^1].MessageId == _pageEnd ? "-" : page[^1].MessageId;
        }

        // Cache only IDs. Do not acquire a lease until a slot is free. Claim rechecks idle time.
        var stale = new List<RedisValue>();
        while (stale.Count < capacity && _candidates.TryDequeue(out var id))
            if (!_active.ContainsKey(id)) stale.Add(id);
        if (_cursor == "-" && _candidates.Count == 0)
            _lastClaimScan = _options.TimeProvider.GetTimestamp();

        if (stale.Count == 0) return 0;
        var results = await Task.WhenAll(stale.Select(id => ClaimAndDispatchAsync(id, minIdle, ct)));
        return results.Count(claimed => claimed);
    }

    private async Task<bool> ClaimAndDispatchAsync(RedisValue entryId, long minIdle, CancellationToken ct)
    {
        Delivery? delivery;
        try { delivery = await ClaimAsync(entryId, minIdle); }
        catch (Exception ex) when (DelayQueueService<T>.IsTransient(ex))
        {
            // Do not strand successful claims from the same page because one result is uncertain.
            _logger.LogWarning(ex, "[DelayQ:{Queue}] Could not confirm claim of {EntryId}.", _options.QueueName, entryId);
            return false;
        }
        if (delivery is null) return false;
        // Waiting for the slowest response before tracking this lease could allow a second takeover.
        await DispatchAsync(delivery, ct);
        DelayQueueTelemetry.Reclaimed.Add(1, DelayQueueTelemetry.Queue(_options.QueueName));
        return true;
    }

    private async Task<Delivery?> ClaimAsync(RedisValue entryId, long minIdle)
    {
        var requestedAt = _options.TimeProvider.GetTimestamp();
        var result = (RedisResult[])(await _db.ScriptEvaluateAsync(LuaScripts.Claim, new
        {
            readyKey = _keys.ReadyStream,
            dlqKey = _keys.DeadLetterStream,
            inFlightKey = _keys.InFlightHash,
            delayKey = _keys.DelayZSet,
            payloadsKey = _keys.PayloadsHash,
            group = _options.ConsumerGroup,
            consumer = Name,
            entryId,
            minIdle,
            now = _options.TimeProvider.GetUtcNow().ToString("O")
        }, _options.ScriptFlags))!;
        if (result.Length == 0) return null;
        if ((long)result[0] == 0)
        {
            _logger.LogWarning("[DelayQ:{Queue}] Stream entry {EntryId} is missing from the PEL's source stream.",
                _options.QueueName, entryId);
            DelayQueueTelemetry.DeadLetters.Add(1, DelayQueueTelemetry.Queue(_options.QueueName));
            return null;
        }
        var fields = (RedisValue[])result[1]!;
        var values = new NameValueEntry[fields.Length / 2];
        for (var i = 0; i < values.Length; i++)
            values[i] = new NameValueEntry(fields[i * 2], fields[i * 2 + 1]);
        return new Delivery(new StreamEntry(entryId, values), (long)result[0], Name, requestedAt);
    }

    private async Task<bool> TryRenewAsync(RedisValue entryId, string consumer, long deliveryCount)
        => (int)await _db.ScriptEvaluateAsync(LuaScripts.Renew, new
        {
            readyKey = _keys.ReadyStream,
            group = _options.ConsumerGroup,
            consumer,
            entryId,
            deliveryCount
        }, _options.ScriptFlags) == 1;

    public async Task RenewOnceAsync(CancellationToken ct)
    {
        await Task.WhenAll(_active.Select(pair => RenewDeliveryAsync(pair.Value)));
        await Task.Delay(_options.PelClaimAfter / 3, _options.TimeProvider, ct);
    }

    private async Task RenewDeliveryAsync(Delivery delivery)
    {
        var id = delivery.Entry.Id;
        if (delivery.LeaseLost.IsCancellationRequested ||
            await TryRenewAsync(id, delivery.Consumer, delivery.Count)) return;
        lock (delivery)
        {
            if (!_active.TryGetValue(id, out var current) || !ReferenceEquals(current, delivery)) return;
            // A synchronous callback registered by a handler must not stall other leases.
            // Only the owning handler slot waits for these callbacks before disposing its source.
            delivery.Cancellation = CancelLostAsync(delivery);
        }
    }

    private async Task CancelLostAsync(Delivery delivery)
    {
        try { await delivery.LeaseLost.CancelAsync(); }
        catch (AggregateException ex)
        {
            _logger.LogError(ex, "[DelayQ:{Queue}] A cancellation callback failed for {EntryId}.",
                _options.QueueName, delivery.Entry.Id);
        }
    }

    public async Task ProcessOnceAsync(CancellationToken ct)
    {
        var delivery = await _channel.Reader.ReadAsync(ct);
        try
        {
            delivery.ThrowIfStopped(ct);
            await ProcessEntryAsync(delivery, ct);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested || delivery.LeaseLost.IsCancellationRequested)
        {
            // Leave interrupted work pending for recovery.
        }
        finally
        {
            lock (delivery) _active.TryRemove(delivery.Entry.Id, out _);
            await delivery.Cancellation;
            delivery.LeaseLost.Dispose();
            _slots.Release();
        }
    }
}
