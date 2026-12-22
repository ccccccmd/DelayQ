using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;

namespace DelayQ.Internal;

/// <summary>Supervises all loops, including each handler slot. An unexpected exit stops its siblings.</summary>
internal sealed class DelayQueueService<T>(
    IConnectionMultiplexer redis,
    DelayQueueOptions options,
    IDelayMessageHandler<T> handler,
    ILogger<DelayQueueService<T>> logger,
    IHostApplicationLifetime? lifetime) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await Task.Yield();
        // Stop handlers through CancelAsync below so their callbacks can't throw into Host.StopAsync.
        using var stopping = new CancellationTokenSource();
        var ct = stopping.Token;
        var keys = new RedisKeyHelper(options);
        var db = redis.GetDatabase();
        var scanner = new ScanWorker(db, options, keys, logger);
        using var consumer = new ConsumerWorker<T>(db, options, keys, handler, logger);
        await RunWithRecoveryAsync(consumer.EnsureGroupAsync, stoppingToken, once: true);
        stoppingToken.ThrowIfCancellationRequested();

        logger.LogInformation("[DelayQ:{Queue}] Started consumer {Consumer} in group {Group}.",
            options.QueueName, consumer.Name, options.ConsumerGroup);
        Action notifyReader = consumer.NotifyReady;
        var tasks = new List<Task>
        {
            RunWithRecoveryAsync(() => scanner.ScanAndWaitAsync(notifyReader, ct), ct),
            RunWithRecoveryAsync(() => consumer.ReadOnceAsync(ct), ct),
            RunWithRecoveryAsync(() => consumer.RenewOnceAsync(ct), ct,
                maxBackoffMs: (int)Math.Clamp(options.PelClaimAfter.TotalMilliseconds / 6, 1, 5000))
        };
        for (var i = 0; i < options.MaxConcurrency; i++)
            tasks.Add(RunWithRecoveryAsync(() => consumer.ProcessOnceAsync(ct), ct));

        var shutdown = Task.Delay(Timeout.Infinite, stoppingToken);
        var first = await Task.WhenAny(tasks.Append(shutdown));
        if (!stoppingToken.IsCancellationRequested)
        {
            // Notify the host before draining. A handler may ignore its cancellation token.
            logger.LogCritical(first.Exception, "[DelayQ:{Queue}] A worker stopped unexpectedly.", options.QueueName);
            lifetime?.StopApplication();
        }
        try { await stopping.CancelAsync(); }
        catch (AggregateException ex)
        {
            // A user callback must not hide the worker fault or skip draining the other slots.
            logger.LogError(ex, "[DelayQ:{Queue}] A shutdown callback failed.", options.QueueName);
        }
        try
        {
            await Task.WhenAll(tasks);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { }

        if (!stoppingToken.IsCancellationRequested)
            throw new InvalidOperationException($"DelayQ worker for '{options.QueueName}' stopped unexpectedly.");
    }

    private async Task RunWithRecoveryAsync(Func<Task> step, CancellationToken ct,
        bool once = false, int maxBackoffMs = 5000)
    {
        var initialDelay = Math.Min(100, maxBackoffMs);
        var delayMs = initialDelay;
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await step();
                if (once) return;
                // A successful iteration breaks a series of consecutive transient failures.
                delayMs = initialDelay;
            }
            catch (Exception ex) when (IsTransient(ex))
            {
                // Never translate a Redis failure into a business retry. An unconfirmed entry stays in the PEL.
                logger.LogWarning(ex, "[DelayQ:{Queue}] Redis operation interrupted. Retrying in {Delay} ms.",
                    options.QueueName, delayMs);
                await Task.Delay(TimeSpan.FromMilliseconds(delayMs), options.TimeProvider, ct);
                delayMs = Math.Min(delayMs * 2, maxBackoffMs);
            }
        }
    }

    internal static bool IsTransient(Exception ex) =>
        ex is RedisConnectionException or RedisTimeoutException ||
        ex is RedisServerException && ex.Message.Split(' ', 2)[0] is
            "NOGROUP" or "LOADING" or "TRYAGAIN" or "READONLY" or "CLUSTERDOWN" or
            "BUSY" or "MASTERDOWN" or "NOREPLICAS";
}
