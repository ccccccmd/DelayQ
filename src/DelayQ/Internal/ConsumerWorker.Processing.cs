using System.Diagnostics;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;

namespace DelayQ.Internal;

internal sealed partial class ConsumerWorker<T>
{
    private async Task ProcessEntryAsync(Delivery delivery, CancellationToken ct)
    {
        var id = delivery.Entry["msgId"].ToString();
        var json = (byte[]?)delivery.Entry["payload"] ?? [];
        MessageEnvelope<T> envelope;
        try
        {
            envelope = MessageEnvelope<T>.Read(id, json, _options.JsonOptions);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // DTO constructors and user converters can throw exceptions other than JsonException.
            _logger.LogError(ex, "[DelayQ:{Queue}] Invalid envelope for entry {EntryId}.",
                _options.QueueName, delivery.Entry.Id);
            await FinishAsync(delivery, "invalid", "deserialization_error", ct);
            return;
        }

        var message = new DelayMessage<T>
        {
            MessageId = envelope.MessageId,
            DeliveryId = envelope.DeliveryId,
            Payload = envelope.Payload,
            EnqueuedAt = envelope.EnqueuedAt,
            ExecuteAt = envelope.ExecuteAt,
            RetryCount = envelope.RetryCount
        };

        var clock = _options.TimeProvider;
        // A delayed Redis reply, scheduler pause or slow converter can outlive the original lease.
        // Recheck only slow deliveries, before business code and outside the business retry path.
        if (clock.GetElapsedTime(delivery.RequestedAt) >= _options.PelClaimAfter / 2)
        {
            delivery.ThrowIfStopped(ct);
            var check = clock.GetTimestamp();
            if (!await TryRenewAsync(delivery.Entry.Id, delivery.Consumer, delivery.Count) ||
                clock.GetElapsedTime(check) >= _options.PelClaimAfter) return;
        }
        using var activity = DelayQueueTelemetry.Start("process", ActivityKind.Consumer, _options.QueueName, envelope.TraceParent);
        var tag = DelayQueueTelemetry.Queue(_options.QueueName);
        var start = clock.GetTimestamp();
        DelayQueueTelemetry.ScheduleLag.Record((clock.GetUtcNow() - message.ExecuteAt).TotalSeconds, tag);
        Exception? failure = null;
        try
        {
            // Deserialization may have run user code while the lease was being revoked.
            using var processing = CancellationTokenSource.CreateLinkedTokenSource(ct, delivery.LeaseLost.Token);
            delivery.ThrowIfStopped(ct);
            await _handler.HandleAsync(message, processing.Token);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested || delivery.LeaseLost.IsCancellationRequested)
        {
            return;
        }
        catch (Exception ex)
        {
            failure = ex;
            activity?.SetStatus(ActivityStatusCode.Error, ex.GetType().Name);
            DelayQueueTelemetry.Failed.Add(1, tag);
        }
        finally
        {
            DelayQueueTelemetry.HandlerDuration.Record(clock.GetElapsedTime(start).TotalSeconds, tag);
        }

        // An ACK error must never be counted as a business failure or trigger an extra retry.
        delivery.ThrowIfStopped(ct);
        if (failure is null)
        {
            await FinishAsync(delivery, "success", "", ct);
            return;
        }

        _logger.LogWarning(failure, "[DelayQ:{Queue}] Handler failed for {MessageId} on attempt {Attempt}.",
            _options.QueueName, id, (long)message.RetryCount + 1);
        TimeSpan? delay;
        try
        {
            delay = message.RetryCount < _options.MaxRetries
                ? _options.RetryDelay(message.RetryCount + 1, failure) : null;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "[DelayQ:{Queue}] Retry policy failed for {MessageId}.", _options.QueueName, id);
            await FinishAsync(delivery, "dead", "retry_policy_error", ct);
            return;
        }

        // Avoid persisting exception messages with potentially sensitive values in Redis.
        if (delay is null)
        {
            await FinishAsync(delivery, "dead", failure.GetType().Name, ct);
            return;
        }

        var now = clock.GetUtcNow();
        var next = delay.Value > DateTimeOffset.MaxValue - now ? DateTimeOffset.MaxValue : now + delay.Value;
        byte[] updated;
        try
        {
            updated = MessageEnvelope<T>.Reschedule(json, _options.JsonOptions, next, message.RetryCount + 1);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            _logger.LogError(ex, "[DelayQ:{Queue}] Cannot serialize retry for {MessageId}.", _options.QueueName, id);
            await FinishAsync(delivery, "dead", "serialization_error", ct);
            return;
        }
        await FinishAsync(delivery, "retry", failure.GetType().Name, ct, updated, MessageEnvelope<T>.Score(next));
    }

    private async Task FinishAsync(Delivery delivery, string outcome, string reason,
        CancellationToken ct, byte[]? updated = null, long score = 0)
    {
        delivery.ThrowIfStopped(ct);
        var entry = delivery.Entry;
        var result = (int)await _db.ScriptEvaluateAsync(LuaScripts.Finish, new
        {
            readyKey = _keys.ReadyStream,
            delayKey = _keys.DelayZSet,
            payloadsKey = _keys.PayloadsHash,
            inFlightKey = _keys.InFlightHash,
            dlqKey = _keys.DeadLetterStream,
            group = _options.ConsumerGroup,
            consumer = delivery.Consumer,
            entryId = entry.Id,
            deliveryCount = delivery.Count,
            id = entry["msgId"].IsNull ? RedisValue.EmptyString : entry["msgId"],
            original = outcome == "success" || entry["payload"].IsNull ? RedisValue.EmptyString : entry["payload"],
            outcome,
            reason,
            updated = (RedisValue)(updated ?? []),
            score,
            now = _options.TimeProvider.GetUtcNow().ToString("O")
        }, _options.ScriptFlags);

        var tag = DelayQueueTelemetry.Queue(_options.QueueName);
        switch (result)
        {
            case 0:
                _logger.LogWarning("[DelayQ:{Queue}] Skipped stale completion for entry {EntryId}.",
                    _options.QueueName, entry.Id);
                break;
            case 1: DelayQueueTelemetry.Processed.Add(1, tag); break;
            case 2: DelayQueueTelemetry.Retried.Add(1, tag); break;
            case 3: DelayQueueTelemetry.DeadLetters.Add(1, tag); break;
        }
    }
}
