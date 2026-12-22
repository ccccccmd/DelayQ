using StackExchange.Redis;

namespace DelayQ.Internal;

internal sealed partial class DelayQueueProducer<T>
{
    public async Task<DelayQueueStatistics> GetStatisticsAsync(CancellationToken ct = default)
    {
        var (ready, pending) = await ReadGroupCountsAsync(ct);
        var now = _options.TimeProvider.GetUtcNow();
        var scheduled = await GetDelayingCountAsync(ct);
        var dead = await GetDeadLetterCountAsync(ct);
        var overdue = await _db.SortedSetLengthAsync(_keys.DelayZSet, double.NegativeInfinity, now.ToUnixTimeMilliseconds());
        var oldest = await _db.SortedSetRangeByRankWithScoresAsync(_keys.DelayZSet, 0, 0);
        var lag = oldest.Length == 0 ? (TimeSpan?)null :
            TimeSpan.FromMilliseconds(Math.Max(0, now.ToUnixTimeMilliseconds() - oldest[0].Score));
        TimeSpan? oldestPendingAge = null;
        if (pending > 0)
        {
            // Redis stream IDs include the append timestamp, independent of lease renewals.
            var info = await _db.StreamPendingAsync(_keys.ReadyStream, _options.ConsumerGroup);
            var first = info.LowestPendingMessageId.ToString();
            var dash = first.IndexOf('-');
            if (dash > 0 && long.TryParse(first.AsSpan(0, dash), out var timestamp))
                oldestPendingAge = TimeSpan.FromMilliseconds(Math.Max(0, now.ToUnixTimeMilliseconds() - timestamp));
        }
        return new DelayQueueStatistics(scheduled, ready, pending, dead, overdue, lag, oldestPendingAge);
    }

    private async Task<(long Ready, long Pending)> ReadGroupCountsAsync(CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        try
        {
            var groups = await _db.StreamGroupInfoAsync(_keys.ReadyStream);
            if (groups.Length == 0)
                return (await _db.StreamLengthAsync(_keys.ReadyStream), 0);
            if (groups.Length != 1 || groups[0].Name != _options.ConsumerGroup)
                throw new InvalidOperationException("A different consumer group is using this queue.");

            var group = groups[0];
            if (group.Lag.HasValue)
                return (group.Lag.Value, group.PendingMessageCount);

            // Redis before 7 and groups with unknown lag: older DelayQ versions left ACKed records in the stream.
            // Fix the upper bound so a busy writer cannot extend this operation indefinitely.
            RedisValue upper = "+";
            RedisValue cursor = group.LastDeliveredId;
            long count = 0;
            while (true)
            {
                ct.ThrowIfCancellationRequested();
                var page = (RedisResult[])(await _db.ScriptEvaluateAsync(LuaScripts.CountUnread, new
                {
                    readyKey = _keys.ReadyStream, cursor, upper, maxBytes = _options.MaxBatchPayloadBytes
                }, _options.ScriptFlags))!;
                count += (long)page[0];
                if (page.Length == 1) return (count, group.PendingMessageCount);
                cursor = (RedisValue)page[1];
                upper = (RedisValue)page[2];
            }
        }
        catch (RedisServerException ex) when (ex.Message.Contains("no such key", StringComparison.OrdinalIgnoreCase))
        {
            return (0, 0);
        }
    }

    public async Task<IReadOnlyList<DeadLetterEntry>> GetDeadLettersAsync(
        int count = 50, string? afterId = null, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        if (count is < 1 or > 1000) throw new ArgumentOutOfRangeException(nameof(count));
        var entries = await _db.StreamReadAsync(_keys.DeadLetterStream, afterId ?? "0-0", count);
        return entries.Select(entry => new DeadLetterEntry(
            entry.Id.ToString(), entry["msgId"].ToString(), entry["payload"].ToString(),
            entry["reason"].ToString(), DateTimeOffset.TryParse(entry["failedAt"].ToString(), out var time) ? time : null,
            (string?)entry["sourceId"]
        )).ToArray();
    }

    public async Task<bool> ReplayAsync(string entryId, TimeSpan delay = default, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        ArgumentException.ThrowIfNullOrWhiteSpace(entryId);
        var entries = await _db.StreamRangeAsync(_keys.DeadLetterStream, entryId, entryId, count: 1);
        if (entries.Length == 0 || entries[0].Id != entryId) return false;
        var id = entries[0]["msgId"].ToString();
        var original = entries[0]["payload"];
        if (string.IsNullOrWhiteSpace(id) || original.IsNullOrEmpty) return false;
        var now = _options.TimeProvider.GetUtcNow();
        var executeAt = now.Add(delay);
        var json = (byte[])original!;
        byte[] updated;
        try
        {
            MessageEnvelope<T>.Read(id, json, _options.JsonOptions);
            updated = MessageEnvelope<T>.Reschedule(json, _options.JsonOptions, executeAt, 0, now);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return false;
        }
        ct.ThrowIfCancellationRequested();
        var result = await _db.ScriptEvaluateAsync(LuaScripts.Replay, new
        {
            dlqKey = _keys.DeadLetterStream,
            delayKey = _keys.DelayZSet,
            payloadsKey = _keys.PayloadsHash,
            inFlightKey = _keys.InFlightHash,
            entryId,
            id,
            original,
            updated,
            score = MessageEnvelope<T>.Score(executeAt)
        }, _options.ScriptFlags);
        if ((int)result == 0) return false;
        DelayQueueTelemetry.Enqueued.Add(1, DelayQueueTelemetry.Queue(_options.QueueName));
        return true;
    }

    public async Task<bool> DeleteDeadLetterAsync(string entryId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        ArgumentException.ThrowIfNullOrWhiteSpace(entryId);
        return await _db.StreamDeleteAsync(_keys.DeadLetterStream, [entryId]) == 1;
    }
}
