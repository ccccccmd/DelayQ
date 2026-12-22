using Microsoft.Extensions.Logging;
using StackExchange.Redis;

namespace DelayQ.Internal;

/// <summary>Concurrent schedulers can safely run the same bounded move script.</summary>
internal sealed class ScanWorker(
    IDatabase db, DelayQueueOptions options, RedisKeyHelper keys, ILogger logger)
{
    public async Task ScanAndWaitAsync(Action notifyReader, CancellationToken ct)
    {
        var (moved, wait) = await ScanOnceAsync();
        if (moved > 0) notifyReader();
        if (wait > TimeSpan.Zero)
            await Task.Delay(wait, options.TimeProvider, ct);
    }

    internal async Task<(int Moved, TimeSpan Wait)> ScanOnceAsync()
    {
        var now = options.TimeProvider.GetUtcNow();
        var result = (RedisResult[])(await db.ScriptEvaluateAsync(LuaScripts.MoveDue, new
        {
            delayKey = keys.DelayZSet,
            payloadsKey = keys.PayloadsHash,
            inFlightKey = keys.InFlightHash,
            readyKey = keys.ReadyStream,
            group = options.ConsumerGroup,
            dlqKey = keys.DeadLetterStream,
            nowMs = now.ToUnixTimeMilliseconds(),
            now = now.ToString("O"),
            batchSize = Math.Min(options.ScanBatchSize, 1000),
            maxBytes = options.MaxBatchPayloadBytes
        }, options.ScriptFlags))!;

        var missing = (int)result[1];
        if (missing > 0)
        {
            logger.LogError("[DelayQ:{Queue}] Sent {Count} schedules without payloads to the DLQ.",
                options.QueueName, missing);
            DelayQueueTelemetry.DeadLetters.Add(missing, DelayQueueTelemetry.Queue(options.QueueName));
        }
        // Never sleep past a known deadline. Keep the idle interval as the cap for new arrivals.
        var wait = options.PollingInterval;
        if (result.Length > 2)
        {
            var untilNext = (double)result[2] - options.TimeProvider.GetUtcNow().ToUnixTimeMilliseconds();
            wait = TimeSpan.FromMilliseconds(Math.Clamp(untilNext, 0, wait.TotalMilliseconds));
        }
        return ((int)result[0], wait);
    }
}
