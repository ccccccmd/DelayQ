namespace DelayQ.Internal;

/// <summary>
/// Internal envelope stored in the payloads hash. Carries routing metadata alongside the payload.
/// </summary>
internal sealed class MessageEnvelope<T>
{
    public required string MessageId { get; init; }
    public required T Payload { get; init; }
    public required DateTimeOffset EnqueuedAt { get; init; }
    public required DateTimeOffset ExecuteAt { get; init; }
    public int RetryCount { get; init; }
}
