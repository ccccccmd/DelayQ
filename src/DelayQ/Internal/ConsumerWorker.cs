using System.Text.Json;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;

namespace DelayQ.Internal;

/// <summary>
/// Background worker that reads messages from the ready Stream, dispatches them
/// to a user-provided <see cref="IDelayMessageHandler{T}"/>, ACKs on success,
/// or re-enqueues with exponential backoff on failure, ultimately sending to DLQ.
/// </summary>
internal sealed class ConsumerWorker<T>
{
    private readonly IConnectionMultiplexer _redis;
    private readonly DelayQueueOptions _options;
    private readonly RedisKeyHelper _keys;
    private readonly IDelayMessageHandler<T> _handler;
    private readonly ILogger _logger;

    public ConsumerWorker(
        IConnectionMultiplexer redis,
        DelayQueueOptions options,
        RedisKeyHelper keys,
        IDelayMessageHandler<T> handler,
        ILogger logger)
    {
        _redis = redis;
        _options = options;
        _keys = keys;
        _handler = handler;
        _logger = logger;
    }

    public async Task RunAsync(CancellationToken ct)
    {
        _logger.LogInformation("[DelayQ:{Queue}] ConsumerWorker started (group={Group}, consumer={Consumer}).",
            _options.QueueName, _options.ConsumerGroup, _options.ConsumerName);

        // Use a bounded Channel as an in-process dispatch queue so we can control concurrency
        var channel = Channel.CreateBounded<StreamEntry>(new BoundedChannelOptions(_options.MaxConcurrency * 2)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleWriter = true
        });

        // Producer task: read from Redis Stream → write to channel
        var readerTask = ReadStreamLoopAsync(channel.Writer, ct);

        // Consumer tasks: read from channel → invoke handler
        var workers = Enumerable.Range(0, _options.MaxConcurrency)
            .Select(_ => ProcessChannelLoopAsync(channel.Reader, ct))
            .ToArray();

        await readerTask;
        await Task.WhenAll(workers);

        _logger.LogInformation("[DelayQ:{Queue}] ConsumerWorker stopped.", _options.QueueName);
    }

    // -----------------------------------------------------------------
    // Redis Stream reader (single producer)
    // -----------------------------------------------------------------

    private async Task ReadStreamLoopAsync(ChannelWriter<StreamEntry> writer, CancellationToken ct)
    {
        var db = _redis.GetDatabase();

        try
        {
            while (!ct.IsCancellationRequested)
            {
                StreamEntry[]? entries = null;
                try
                {
                    entries = await db.StreamReadGroupAsync(
                        _keys.ReadyStream,
                        _options.ConsumerGroup,
                        _options.ConsumerName,
                        StreamPosition.NewMessages,
                        count: _options.ConsumeBatchSize,
                        noAck: false);
                }
                catch (RedisException ex) when (ex.Message.Contains("no such key")
                                             || ex.Message.Contains("NOGROUP"))
                {
                    // Stream or group not yet created — wait for ScanWorker to bootstrap it
                    await Task.Delay(_options.PollingInterval, ct);
                    continue;
                }

                if (entries is null || entries.Length == 0)
                {
                    // No new messages — do a blocking-style wait
                    await Task.Delay(_options.PollingInterval, ct);
                    continue;
                }

                foreach (var entry in entries)
                {
                    await writer.WriteAsync(entry, ct);
                }
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested) { }
        finally
        {
            writer.Complete();
        }
    }

    // -----------------------------------------------------------------
    // Parallel message processors
    // -----------------------------------------------------------------

    private async Task ProcessChannelLoopAsync(ChannelReader<StreamEntry> reader, CancellationToken ct)
    {
        await foreach (var entry in reader.ReadAllAsync(ct))
        {
            await ProcessEntryAsync(entry, ct);
        }
    }

    private async Task ProcessEntryAsync(StreamEntry entry, CancellationToken ct)
    {
        var db = _redis.GetDatabase();

        // Extract fields from stream entry
        var msgId = entry["msgId"].ToString();
        var payloadJson = entry["payload"].ToString();

        MessageEnvelope<T>? envelope;
        try
        {
            envelope = JsonSerializer.Deserialize<MessageEnvelope<T>>(payloadJson, _options.JsonOptions);
        }
        catch (JsonException ex)
        {
            _logger.LogError(ex, "[DelayQ:{Queue}] Failed to deserialize message {MsgId}. Moving to DLQ.", _options.QueueName, msgId);
            await MoveToDlqAsync(db, entry.Id, msgId, payloadJson, "deserialization_error");
            return;
        }

        if (envelope is null)
        {
            await AckAndCleanAsync(db, entry.Id, msgId);
            return;
        }

        var message = new DelayMessage<T>
        {
            MessageId = envelope.MessageId,
            Payload = envelope.Payload,
            EnqueuedAt = envelope.EnqueuedAt,
            ExecuteAt = envelope.ExecuteAt,
            RetryCount = envelope.RetryCount
        };

        try
        {
            await _handler.HandleAsync(message, ct);
            // Success: ACK the stream entry and delete the payload from Hash
            await AckAndCleanAsync(db, entry.Id, msgId);

            _logger.LogDebug("[DelayQ:{Queue}] Message {MsgId} handled successfully.", _options.QueueName, msgId);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Shutting down — don't ACK, message will be reclaimed after restart
        }
        catch (Exception ex)
        {
            await HandleFailureAsync(db, entry, envelope, message, ex, ct);
        }
    }

    // -----------------------------------------------------------------
    // Failure handling: retry with exponential backoff or send to DLQ
    // -----------------------------------------------------------------

    private async Task HandleFailureAsync(
        IDatabase db,
        StreamEntry entry,
        MessageEnvelope<T> envelope,
        DelayMessage<T> message,
        Exception ex,
        CancellationToken ct)
    {
        var nextRetry = message.RetryCount + 1;

        if (nextRetry > _options.MaxRetries)
        {
            _logger.LogError(ex,
                "[DelayQ:{Queue}] Message {MsgId} exhausted {MaxRetries} retries. Moving to DLQ.",
                _options.QueueName, message.MessageId, _options.MaxRetries);

            var payloadJson = entry["payload"].ToString();
            await MoveToDlqAsync(db, entry.Id, message.MessageId, payloadJson, ex.Message);
        }
        else
        {
            // Exponential backoff: base * 2^(retry - 1)
            var backoff = _options.RetryBaseDelay * Math.Pow(2, nextRetry - 1);
            var nextExecuteAt = DateTimeOffset.UtcNow.Add(backoff);

            _logger.LogWarning(ex,
                "[DelayQ:{Queue}] Message {MsgId} failed. Retry {Retry}/{Max} scheduled at {At}.",
                _options.QueueName, message.MessageId, nextRetry, _options.MaxRetries, nextExecuteAt);

            // Update envelope with new retry count and re-enqueue into delay ZSet
            var updatedEnvelope = new MessageEnvelope<T>
            {
                MessageId = envelope.MessageId,
                Payload = envelope.Payload,
                EnqueuedAt = envelope.EnqueuedAt,
                ExecuteAt = nextExecuteAt,
                RetryCount = nextRetry
            };

            var updatedJson = JsonSerializer.Serialize(updatedEnvelope, _options.JsonOptions);
            var score = nextExecuteAt.ToUnixTimeMilliseconds();

            var batch = db.CreateBatch();
            // Update payload in hash with incremented retry count
            var t1 = batch.HashSetAsync(_keys.PayloadsHash, message.MessageId, updatedJson);
            // Re-add to delay ZSet with new score
            var t2 = batch.SortedSetAddAsync(_keys.DelayZSet, message.MessageId, score);
            // ACK the stream entry so it leaves the PEL
            var t3 = batch.StreamAcknowledgeAsync(_keys.ReadyStream, _options.ConsumerGroup, entry.Id);
            batch.Execute();
            await Task.WhenAll(t1, t2, t3);
        }
    }

    // -----------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------

    private async Task AckAndCleanAsync(IDatabase db, RedisValue streamEntryId, string msgId)
    {
        var batch = db.CreateBatch();
        var t1 = batch.StreamAcknowledgeAsync(_keys.ReadyStream, _options.ConsumerGroup, streamEntryId);
        var t2 = batch.HashDeleteAsync(_keys.PayloadsHash, msgId);
        batch.Execute();
        await Task.WhenAll(t1, t2);
    }

    private async Task MoveToDlqAsync(IDatabase db, RedisValue streamEntryId, string msgId, string payloadJson, string reason)
    {
        var batch = db.CreateBatch();
        var t1 = batch.StreamAddAsync(_keys.DeadLetterStream, new NameValueEntry[]
        {
            new("msgId", msgId),
            new("payload", payloadJson),
            new("reason", reason),
            new("failedAt", DateTimeOffset.UtcNow.ToString("O"))
        });
        var t2 = batch.StreamAcknowledgeAsync(_keys.ReadyStream, _options.ConsumerGroup, streamEntryId);
        var t3 = batch.HashDeleteAsync(_keys.PayloadsHash, msgId);
        batch.Execute();
        await Task.WhenAll(t1, t2, t3);
    }
}
