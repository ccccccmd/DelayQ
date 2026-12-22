using DelayQ;

namespace DelayQ.Sample;

/// <summary>Enqueues some test messages at startup then exits.</summary>
public class ProducerWorker : BackgroundService
{
    private readonly IDelayQueue<OrderMessage> _queue;
    private readonly IDelayQueue<PaymentReminder> _reminders;
    private readonly ILogger<ProducerWorker> _logger;

    public ProducerWorker(IDelayQueue<OrderMessage> queue, IDelayQueue<PaymentReminder> reminders,
        ILogger<ProducerWorker> logger)
    {
        _queue = queue;
        _reminders = reminders;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("[Producer] Enqueueing test messages...");

        // Normal message: fires in 5 seconds
        var id1 = await _queue.EnqueueAsync(
            new OrderMessage("order-001", 99.99m, "USD"),
            delay: TimeSpan.FromSeconds(5));
        _logger.LogInformation("[Producer] Enqueued order-001 → id={Id}, fires in 5s", id1);
        await _reminders.EnqueueAsync(new PaymentReminder("order-001"), TimeSpan.FromSeconds(3), ct: stoppingToken);

        // Cancellable message: fires in 30 seconds but we'll cancel it
        var id2 = await _queue.EnqueueAsync(
            new OrderMessage("order-002", 49.99m, "EUR"),
            delay: TimeSpan.FromSeconds(30),
            messageId: "cancellable-order-002");
        _logger.LogInformation("[Producer] Enqueued order-002 → id={Id}, fires in 30s", id2);

        await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
        var cancelled = await _queue.CancelAsync("cancellable-order-002");
        _logger.LogInformation("[Producer] Cancel order-002 → {Result}", cancelled ? "SUCCESS" : "NOT FOUND");

        // Message that will fail twice then succeed
        var id3 = await _queue.EnqueueAsync(
            new OrderMessage("fail-me", 1m, "GBP"),
            delay: TimeSpan.FromSeconds(8));
        _logger.LogInformation("[Producer] Enqueued fail-me → id={Id}, fires in 8s (will retry)", id3);

        // Batch enqueue
        await _queue.EnqueueBatchAsync(
        [
            (new OrderMessage("batch-001", 10m, "USD"), TimeSpan.FromSeconds(12)),
            (new OrderMessage("batch-002", 20m, "USD"), TimeSpan.FromSeconds(14)),
            (new OrderMessage("batch-003", 30m, "USD"), TimeSpan.FromSeconds(16)),
        ], stoppingToken);
        _logger.LogInformation("[Producer] Enqueued 3 batch messages (12s / 14s / 16s).");

        // Print diagnostics
        await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken);
        var delaying = await _queue.GetDelayingCountAsync();
        var ready = await _queue.GetReadyCountAsync();
        _logger.LogInformation("[Producer] Queue status → Delaying: {D}, Ready: {R}", delaying, ready);
    }
}
