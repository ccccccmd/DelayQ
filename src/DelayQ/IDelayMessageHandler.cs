namespace DelayQ;

/// <summary>
/// Implement this interface to handle messages consumed from the delay queue.
/// Register with AddDelayQ, AddDelayQueue or AddDelayQueueConsumer. Handlers must tolerate redelivery.
/// </summary>
/// <typeparam name="T">The payload type.</typeparam>
public interface IDelayMessageHandler<T>
{
    /// <summary>
    /// Called for each delivery attempt. A crash before acknowledgement can repeat an attempt.
    /// Throw any exception to trigger a retry (up to <see cref="DelayQueueOptions.MaxRetries"/>).
    /// After max retries, the message is moved to the dead-letter queue.
    /// </summary>
    Task HandleAsync(DelayMessage<T> message, CancellationToken ct);
}
