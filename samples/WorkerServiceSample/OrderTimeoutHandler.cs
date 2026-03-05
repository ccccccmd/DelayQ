using DelayQ;

namespace DelayQ.Sample;

/// <summary>
/// Handles order timeout messages — cancel the order if payment not received.
/// </summary>
public class OrderTimeoutHandler : IDelayMessageHandler<OrderMessage>
{
    private readonly ILogger<OrderTimeoutHandler> _logger;

    public OrderTimeoutHandler(ILogger<OrderTimeoutHandler> logger)
        => _logger = logger;

    public Task HandleAsync(DelayMessage<OrderMessage> message, CancellationToken ct)
    {
        _logger.LogInformation(
            "[OrderTimeout] Order {OrderId} timed out. Amount: {Amount} {Currency}. " +
            "Enqueued: {EnqueuedAt:HH:mm:ss}, Executed: {ExecutedAt:HH:mm:ss}, Retry: {Retry}",
            message.Payload.OrderId,
            message.Payload.Amount,
            message.Payload.Currency,
            message.EnqueuedAt,
            message.ExecuteAt,
            message.RetryCount);

        // Simulate occasional failures to demonstrate retry/DLQ
        if (message.Payload.OrderId == "fail-me" && message.RetryCount < 2)
            throw new InvalidOperationException("Simulated handler failure for demo.");

        return Task.CompletedTask;
    }
}
