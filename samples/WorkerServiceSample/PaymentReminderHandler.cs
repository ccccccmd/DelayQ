namespace DelayQ.Sample;

public record PaymentReminder(string OrderId);

public sealed class PaymentReminderHandler(ILogger<PaymentReminderHandler> logger)
    : IDelayMessageHandler<PaymentReminder>
{
    public Task HandleAsync(DelayMessage<PaymentReminder> message, CancellationToken ct)
    {
        logger.LogInformation("[PaymentReminder] Check payment before reminding order {OrderId}.",
            message.Payload.OrderId);
        return Task.CompletedTask;
    }
}
