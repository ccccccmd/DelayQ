namespace DelayQ;

/// <summary>
/// Producer interface for enqueuing delayed messages.
/// </summary>
/// <typeparam name="T">The payload type. Must be JSON-serializable.</typeparam>
public interface IDelayQueue<T>
{
    /// <summary>
    /// Enqueues a message to be delivered after the specified delay.
    /// </summary>
    /// <param name="message">The payload to deliver.</param>
    /// <param name="delay">How long to wait before delivery.</param>
    /// <param name="messageId">
    /// Optional idempotency key. If a message with the same ID already exists in the
    /// delay bucket, its scheduled time will be updated (upsert semantics).
    /// If null, a new GUID is generated automatically.
    /// </param>
    /// <param name="ct">Cancellation token.</param>
    /// <returns>The message ID (generated or provided).</returns>
    Task<string> EnqueueAsync(T message, TimeSpan delay, string? messageId = null, CancellationToken ct = default);

    /// <summary>
    /// Enqueues a message to be delivered at the specified UTC time.
    /// </summary>
    Task<string> EnqueueAsync(T message, DateTimeOffset executeAt, string? messageId = null, CancellationToken ct = default);

    /// <summary>
    /// Sends bounded batches. Earlier batches can be committed if a later batch fails or is cancelled.
    /// </summary>
    Task EnqueueBatchAsync(IEnumerable<(T message, TimeSpan delay)> items, CancellationToken ct = default);

    /// <summary>
    /// Cancels a message that is still waiting in the delay bucket (not yet moved to the ready stream).
    /// Messages already being processed cannot be cancelled.
    /// </summary>
    /// <returns>True if the message was found and cancelled; false if it was not found.</returns>
    Task<bool> CancelAsync(string messageId, CancellationToken ct = default);

    /// <summary>Returns the number of messages currently waiting in the delay bucket.</summary>
    Task<long> GetDelayingCountAsync(CancellationToken ct = default);

    /// <summary>Returns the number of messages in the ready stream awaiting consumption.</summary>
    Task<long> GetReadyCountAsync(CancellationToken ct = default);

    /// <summary>Returns the number of messages in the dead-letter queue.</summary>
    Task<long> GetDeadLetterCountAsync(CancellationToken ct = default);
}
