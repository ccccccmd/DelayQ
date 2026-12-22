using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using StackExchange.Redis;
using Xunit;

namespace DelayQ.Tests;

public sealed class DelayQueueIntegrationTests : RedisTest
{
    [RedisFact]
    public async Task LocalMove_WakesTheReaderBeforeTheLongPollingInterval()
    {
        var received = Signal();
        var host = Consumer((_, _) =>
        {
            received.TrySetResult();
            return Task.CompletedTask;
        }, o =>
        {
            o.PollingInterval = TimeSpan.FromSeconds(10);
            o.ConsumePollingInterval = TimeSpan.FromSeconds(10);
            o.PelClaimInterval = TimeSpan.FromSeconds(10);
        });
        var due = DateTimeOffset.UtcNow.AddMilliseconds(400);
        await Queue(host).EnqueueAsync("known deadline", due);
        await host.StartAsync();
        await received.Task.WaitAsync(TimeSpan.FromSeconds(4));
        Assert.True(DateTimeOffset.UtcNow >= due);
        await UntilAsync(async () => await Db.HashLengthAsync(Keys.PayloadsHash) == 0);
    }

    [RedisFact]
    public async Task ImmediateEnqueue_BeforeStartingHost_RunsAtOrAfterDueTime()
    {
        var handled = Signal();
        DateTimeOffset receivedAt = default;
        DelayMessage<string>? delivery = null;
        var host = Consumer((message, _) =>
        {
            receivedAt = DateTimeOffset.UtcNow;
            delivery = message;
            handled.SetResult();
            return Task.CompletedTask;
        });

        var due = DateTimeOffset.FromUnixTimeMilliseconds(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() + 150);
        var id = await Queue(host).EnqueueAsync("hello", due);
        await host.StartAsync();
        await handled.Task.WaitAsync(Timeout);

        Assert.True(receivedAt >= due);
        Assert.Equal(due, delivery!.ExecuteAt);
        Assert.Equal("hello", delivery.Payload);
        Assert.Equal(id, delivery.MessageId);
        Assert.NotNull(delivery.DeliveryId);
        Assert.Equal(0, delivery.RetryCount);
        await UntilAsync(async () => await Db.StreamLengthAsync(Keys.ReadyStream) == 0);
        Assert.Equal(0, await Queue(host).GetReadyCountAsync());
        Assert.Equal(0, await Db.HashLengthAsync(Keys.PayloadsHash));
    }

    [RedisFact]
    public async Task Cancel_BeforeExecution_StillAbsentAfterOriginalDeadline()
    {
        var seen = new ConcurrentQueue<string>();
        var host = Consumer((message, _) =>
        {
            seen.Enqueue(message.Payload);
            return Task.CompletedTask;
        }, o => o.MaxConcurrency = 1);
        var queue = Queue(host);
        await queue.EnqueueAsync("cancel", TimeSpan.FromMilliseconds(60), "id");
        Assert.True(await queue.CancelAsync("id"));
        Assert.False(await Db.HashExistsAsync(Keys.PayloadsHash, "id"));
        Assert.Equal(0, await queue.GetDelayingCountAsync());

        await queue.EnqueueAsync("later", TimeSpan.FromMilliseconds(120));
        await host.StartAsync();
        await UntilAsync(() => Task.FromResult(seen.Contains("later")));
        Assert.Equal(["later"], seen.ToArray());
    }

    [RedisFact]
    public async Task ProducerOnly_DoesNotStartWorkers_AndMissingCancelReturnsFalse()
    {
        var host = Producer();
        Assert.Empty(host.Services.GetServices<IHostedService>());
        Assert.False(await Queue(host).CancelAsync("absent"));
        Assert.Equal(0, await Queue(host).GetReadyCountAsync());
        Assert.Equal(0, await Queue(host).GetDeadLetterCountAsync());
        Assert.Empty(await Admin(host).GetDeadLettersAsync());
    }

    [RedisFact]
    public async Task Upsert_WritesLastPayloadAndReschedules()
    {
        var seen = new ConcurrentQueue<string>();
        var subscriber = HostWith(services =>
        {
            services.AddSingleton<Func<DelayMessage<string>, CancellationToken, Task>>((msg, _) =>
            {
                seen.Enqueue(msg.Payload);
                return Task.CompletedTask;
            });
            services.AddDelayQueueConsumer<string, Handler>(Configure);
        });
        Assert.Null(subscriber.Services.GetService<IDelayQueue<string>>());
        var producer = Queue(Producer());
        await producer.EnqueueAsync("old", TimeSpan.FromHours(1), "upsert");
        await producer.EnqueueAsync("new", TimeSpan.Zero, "upsert");
        Assert.Equal(1, await producer.GetDelayingCountAsync());
        await subscriber.StartAsync();
        await UntilAsync(async () => await Db.HashLengthAsync(Keys.PayloadsHash) == 0);
        Assert.Equal(["new"], seen.ToArray());
    }

    [RedisFact]
    public async Task HandlerFailure_RetriesWithSameInstanceThenMovesToDlq()
    {
        var deliveries = new ConcurrentQueue<DelayMessage<string>>();
        var host = Consumer((msg, _) =>
        {
            deliveries.Enqueue(msg);
            throw new InvalidOperationException("private business details");
        }, o => o.MaxRetries = 2);
        await host.StartAsync();
        var queue = Queue(host);
        var id = await queue.EnqueueAsync("failing", TimeSpan.Zero);
        await UntilAsync(async () => await queue.GetDeadLetterCountAsync() == 1);
        Assert.Equal([0, 1, 2], deliveries.Select(d => d.RetryCount).ToArray());
        Assert.Single(deliveries.Select(d => d.DeliveryId).Distinct());
        var dead = Assert.Single(await Admin(host).GetDeadLettersAsync());
        Assert.Equal(id, dead.MessageId);
        Assert.Equal("InvalidOperationException", dead.Reason);
        Assert.Equal(0, await Db.HashLengthAsync(Keys.PayloadsHash));
        Assert.Equal(0, (await Admin(host).GetStatisticsAsync()).PendingCount);
        Assert.Equal(0, await queue.GetReadyCountAsync());
    }

    [RedisFact]
    public async Task BatchEnqueue_AllChunksArriveWithUniqueIds()
    {
        var seen = new ConcurrentBag<DelayMessage<string>>();
        var host = Consumer((msg, _) =>
        {
            seen.Add(msg);
            return Task.CompletedTask;
        }, o =>
        {
            o.EnqueueBatchSize = 3;
            o.ScanBatchSize = 7;
            o.StreamMaxLength = 1;
        });
        var payloads = Enumerable.Range(0, 75).Select(n => $"item-{n}").ToArray();
        await Queue(host).EnqueueBatchAsync(payloads.Select(p => (p, TimeSpan.Zero)));
        await host.StartAsync();
        await UntilAsync(async () => await Db.HashLengthAsync(Keys.PayloadsHash) == 0);
        Assert.Equal(payloads.Order(), seen.Select(d => d.Payload).Order());
        Assert.Equal(payloads.Length, seen.Select(d => d.MessageId).Distinct().Count());
    }
}
