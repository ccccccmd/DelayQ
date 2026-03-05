namespace DelayQ;

/// <summary>
/// Implement this interface to handle messages consumed from the delay queue.
/// Register your handler via <c>AddDelayQueueConsumer&lt;TMessage, THandler&gt;()</c>.
/// </summary>
/// <typeparam name="T">The payload type.</typeparam>
public interface IDelayMessageHandler<T>
{
    /// <summary>
    /// Called once for each message when it becomes ready.
    /// Throw any exception to trigger a retry (up to <see cref="DelayQueueOptions.MaxRetries"/>).
    /// After max retries, the message is moved to the dead-letter queue.
    /// </summary>
    Task HandleAsync(DelayMessage<T> message, CancellationToken ct);
}
