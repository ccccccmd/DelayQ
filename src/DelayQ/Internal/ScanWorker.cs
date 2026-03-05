using Microsoft.Extensions.Logging;
using StackExchange.Redis;

namespace DelayQ.Internal;

/// <summary>
/// Background worker that periodically scans the delay ZSet and forwards due messages
/// to the ready Stream. Uses a Redis distributed lock so that only one instance across
/// all replicas performs the scan at any given time.
/// </summary>
internal sealed class ScanWorker
{
    private readonly IConnectionMultiplexer _redis;
    private readonly DelayQueueOptions _options;
    private readonly RedisKeyHelper _keys;
    private readonly LoadedLuaScript _fetchScript;
    private readonly ILogger _logger;

    public ScanWorker(
        IConnectionMultiplexer redis,
        DelayQueueOptions options,
        RedisKeyHelper keys,
        LoadedLuaScript fetchScript,
        ILogger logger)
    {
        _redis = redis;
        _options = options;
        _keys = keys;
        _fetchScript = fetchScript;
        _logger = logger;
    }

    /// <summary>
    /// Runs the scan loop until <paramref name="ct"/> is cancelled.
    /// </summary>
    public async Task RunAsync(CancellationToken ct)
    {
        _logger.LogInformation("[DelayQ:{Queue}] ScanWorker started.", _options.QueueName);

        // Ensure the consumer group exists before we start reading
        await EnsureConsumerGroupAsync();

        // PEL reclaim timer
        using var pelTimer = new PeriodicTimer(_options.PelClaimInterval);
        var pelTask = ReclaimPelLoopAsync(pelTimer, ct);

        try
        {
            while (!ct.IsCancellationRequested)
            {
                try
                {
                    await ScanOnceAsync(ct);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "[DelayQ:{Queue}] ScanWorker error. Retrying in {Interval}.",
                        _options.QueueName, _options.PollingInterval);
                }

                await Task.Delay(_options.PollingInterval, ct);
            }
        }
        finally
        {
            await pelTask;
            _logger.LogInformation("[DelayQ:{Queue}] ScanWorker stopped.", _options.QueueName);
        }
    }

    // -----------------------------------------------------------------
    // Core scan cycle
    // -----------------------------------------------------------------

    private async Task ScanOnceAsync(CancellationToken ct)
    {
        var db = _redis.GetDatabase();
        var lockKey = _keys.ScanLock;
        var lockValue = _options.ConsumerName; // unique per instance
        var lockExpiry = _options.ScanLockExpiry;

        // Try to acquire distributed lock (SET NX EX)
        bool acquired = await db.StringSetAsync(lockKey, lockValue,
            lockExpiry, When.NotExists);

        if (!acquired) return; // Another instance is scanning

        try
        {
            var nowMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            var result = await _fetchScript.EvaluateAsync(db, new
            {
                delayKey = (RedisKey)_keys.DelayZSet,
                nowMs,
                batchSize = _options.ScanBatchSize
            });

            var ids = (RedisValue[])result!;
            if (ids.Length == 0) return;

            _logger.LogDebug("[DelayQ:{Queue}] Scan found {Count} due messages.", _options.QueueName, ids.Length);

            // Fetch payloads from Hash in one call
            var hashFields = ids.Select(id => (RedisValue)id.ToString()).ToArray();
            var payloads = await db.HashGetAsync(_keys.PayloadsHash, hashFields);

            // Write to Stream (pipeline)
            var batch = db.CreateBatch();
            var tasks = new List<Task>();
            var streamKey = _keys.ReadyStream;
            var maxLen = _options.StreamMaxLength > 0 ? (int?)_options.StreamMaxLength : null;

            for (int i = 0; i < ids.Length; i++)
            {
                if (payloads[i].IsNullOrEmpty)
                {
                    // Payload already deleted (cancelled between ZSet fetch and here) — skip
                    continue;
                }

                var fields = new NameValueEntry[]
                {
                    new("msgId", ids[i].ToString()),
                    new("payload", payloads[i])
                };

                Task t = maxLen.HasValue
                    ? batch.StreamAddAsync(streamKey, fields, maxLength: maxLen, useApproximateMaxLength: true)
                    : batch.StreamAddAsync(streamKey, fields);
                tasks.Add(t);
            }

            batch.Execute();
            await Task.WhenAll(tasks);
        }
        finally
        {
            // Release lock only if we still own it (avoid releasing someone else's lock)
            var currentValue = await db.StringGetAsync(lockKey);
            if (currentValue == lockValue)
                await db.KeyDeleteAsync(lockKey);
        }
    }

    // -----------------------------------------------------------------
    // Consumer group bootstrap
    // -----------------------------------------------------------------

    private async Task EnsureConsumerGroupAsync()
    {
        var db = _redis.GetDatabase();
        try
        {
            // Create stream + group if they don't exist. '$' means only new messages.
            await db.StreamCreateConsumerGroupAsync(
                _keys.ReadyStream,
                _options.ConsumerGroup,
                StreamPosition.NewMessages,
                createStream: true);
        }
        catch (RedisException ex) when (ex.Message.Contains("BUSYGROUP"))
        {
            // Group already exists — this is expected on restart
        }
    }

    // -----------------------------------------------------------------
    // PEL (Pending Entry List) reclaim — handles crashed consumers
    // -----------------------------------------------------------------

    private async Task ReclaimPelLoopAsync(PeriodicTimer timer, CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await timer.WaitForNextTickAsync(ct);
                await ReclaimStaleEntriesAsync();
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "[DelayQ:{Queue}] PEL reclaim error.", _options.QueueName);
            }
        }
    }

    private async Task ReclaimStaleEntriesAsync()
    {
        var db = _redis.GetDatabase();
        var minIdle = (long)_options.PelClaimAfter.TotalMilliseconds;

        try
        {
            // Use XPENDING + XCLAIM for Redis 5.0+ compatibility (XAUTOCLAIM requires Redis 6.2+).
            // Query pending entries that have been idle longer than minIdle ms.
            var pending = await db.StreamPendingMessagesAsync(
                _keys.ReadyStream,
                _options.ConsumerGroup,
                count: _options.ConsumeBatchSize,
                consumerName: RedisValue.Null,   // all consumers
                minId: "-",
                maxId: "+"
            );

            if (pending.Length == 0) return;

            // Filter to entries idle long enough
            var staleIds = pending
                .Where(p => p.IdleTimeInMilliseconds >= minIdle)
                .Select(p => p.MessageId)
                .ToArray();

            if (staleIds.Length == 0) return;

            // XCLAIM them to this consumer
            var claimed = await db.StreamClaimAsync(
                _keys.ReadyStream,
                _options.ConsumerGroup,
                _options.ConsumerName,
                minIdle,
                staleIds);

            if (claimed.Length > 0)
            {
                _logger.LogWarning("[DelayQ:{Queue}] Reclaimed {Count} stale PEL entries.",
                    _options.QueueName, claimed.Length);
            }
        }
        catch (RedisException ex) when (ex.Message.Contains("no such key") ||
                                         ex.Message.Contains("ERR no such group"))
        {
            // Stream or group not yet created — ignore
        }
    }
}
