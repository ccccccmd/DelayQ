namespace DelayQ;

/// <summary>
/// Represents a message retrieved from the delay queue for processing.
/// </summary>
/// <typeparam name="T">The payload type.</typeparam>
public sealed class DelayMessage<T>
{
    /// <summary>Unique identifier for the message.</summary>
    public required string MessageId { get; init; }

    /// <summary>Identifies one enqueue across its retries. Null for messages written by older clients.</summary>
    public string? DeliveryId { get; init; }

    /// <summary>The deserialized message payload.</summary>
    public required T Payload { get; init; }

    /// <summary>The UTC time when the message was enqueued.</summary>
    public required DateTimeOffset EnqueuedAt { get; init; }

    /// <summary>The UTC time the message was scheduled to execute.</summary>
    public required DateTimeOffset ExecuteAt { get; init; }

    /// <summary>Number of times this message has been retried (0 = first attempt).</summary>
    public int RetryCount { get; init; }
}
