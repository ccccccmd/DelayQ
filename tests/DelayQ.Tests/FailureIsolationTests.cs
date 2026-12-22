using System.Collections.Concurrent;
using DelayQ.Internal;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using StackExchange.Redis;
using Xunit;

namespace DelayQ.Tests;

public sealed class FailureIsolationTests : RedisTest
{
    [RedisFact]
    public async Task ThrowingCancellationCallback_DoesNotBreakNormalShutdownOrAcknowledge()
    {
        var entered = Signal();
        var host = Consumer(async (_, ct) =>
        {
            using var callback = ct.Register(() => throw new InvalidOperationException("Bad callback"));
            entered.TrySetResult();
            await Task.Delay(System.Threading.Timeout.Infinite, ct);
        });
        await host.StartAsync();
        await Queue(host).EnqueueAsync("order", TimeSpan.Zero, "id");
        await entered.Task.WaitAsync(Timeout);
        await StopAndDisposeAsync(host);
        Assert.Equal(1, (await Db.StreamPendingAsync(Keys.ReadyStream, Group)).PendingMessageCount);
        Assert.True(await Db.HashExistsAsync(Keys.PayloadsHash, "id"));
    }

    [RedisFact]
    public async Task BadRetryPolicy_QuarantinesOnlyTheAffectedMessage()
    {
        var reached = Signal();
        var host = Consumer((msg, _) =>
        {
            if (msg.Payload == "bad") throw new InvalidOperationException();
            reached.TrySetResult();
            return Task.CompletedTask;
        }, o =>
        {
            o.MaxConcurrency = 1;
            o.RetryDelayProvider = (_, _) => throw new TimeoutException("policy failure");
        });
        var queue = Queue(host);
        await host.StartAsync();
        await queue.EnqueueAsync("bad", TimeSpan.Zero);
        await UntilAsync(async () => await queue.GetDeadLetterCountAsync() == 1);
        Assert.Equal("retry_policy_error", Assert.Single(await Admin(host).GetDeadLettersAsync()).Reason);
        await queue.EnqueueAsync("next", TimeSpan.Zero);
        await reached.Task.WaitAsync(Timeout);
        Assert.Equal(1, await queue.GetDeadLetterCountAsync());
    }

    [RedisFact]
    public async Task MutatedMessage_RetryUsesOriginalPayload()
    {
        var received = new ConcurrentQueue<string>();
        var host = HostWith(s =>
        {
            s.AddSingleton(received);
            s.AddDelayQueue<MutablePayload, MutatingHandler>(Configure);
        });
        await host.StartAsync();
        var queue = host.Services.GetRequiredService<IDelayQueue<MutablePayload>>();
        await queue.EnqueueAsync(new MutablePayload { Text = "original" }, TimeSpan.Zero);
        await UntilAsync(async () => await Db.HashLengthAsync(Keys.PayloadsHash) == 0);
        Assert.Equal(["original", "original"], received.ToArray());
    }

    [RedisFact]
    public async Task FaultInScanner_NotifiesHostEvenWhenHandlerIgnoresCancellation()
    {
        var entered = Signal();
        var release = Signal();
        var stopping = Signal();
        var cancelled = Signal();
        var host = Consumer(async (_, ct) =>
        {
            using var registration = ct.Register(() =>
            {
                cancelled.TrySetResult();
                throw new InvalidOperationException("Bad cancellation callback");
            });
            entered.TrySetResult();
            await release.Task;
        });
        var worker = host.Services.GetServices<IHostedService>().OfType<DelayQueueService<string>>().Single();
        var lifetime = host.Services.GetRequiredService<IHostApplicationLifetime>();
        using var registration = lifetime.ApplicationStopping.Register(() => stopping.TrySetResult());
        await host.StartAsync();
        await Queue(host).EnqueueAsync("block", TimeSpan.Zero);
        await entered.Task.WaitAsync(Timeout);
        try
        {
            await Db.StringSetAsync(Keys.DelayZSet, "wrong type");
            await stopping.Task.WaitAsync(Timeout);
            await cancelled.Task.WaitAsync(Timeout);
            Assert.False(worker.ExecuteTask!.IsCompleted);
        }
        finally
        {
            release.TrySetResult();
        }
        Assert.Equal(1, await Db.StreamLengthAsync(Keys.ReadyStream));
        var error = await Assert.ThrowsAsync<RedisServerException>(() => worker.ExecuteTask!.WaitAsync(Timeout));
        Assert.Contains("WRONGTYPE", error.Message);
#if NET11_0_OR_GREATER
        // .NET 11 propagates a failed BackgroundService from Host.StopAsync as well.
        var reported = await Assert.ThrowsAsync<RedisServerException>(() => StopAndDisposeAsync(host));
        Assert.Same(error, reported);
#else
        await StopAndDisposeAsync(host);
#endif
    }

    [RedisFact]
    public async Task OversizedEnvelope_FlushesBeforeReadingAnotherItem()
    {
        var host = HostWith(s => s.AddDelayQueueProducer<string>(o =>
        {
            Configure(o);
            o.MaxBatchPayloadBytes = 128;
        }));
        IEnumerable<(string, TimeSpan)> Items()
        {
            yield return (new string('a', 256), TimeSpan.Zero);
            throw new InvalidOperationException("source interrupted");
        }

        var queue = Queue(host);
        await Assert.ThrowsAsync<InvalidOperationException>(() => queue.EnqueueBatchAsync(Items()));
        Assert.Equal(1, await queue.GetDelayingCountAsync());
    }

    [RedisFact]
    public async Task CancelWhileEnumeratingBatch_LeavesOnlyCommittedChunks()
    {
        var host = HostWith(s => s.AddDelayQueueProducer<string>(o =>
        {
            Configure(o);
            o.EnqueueBatchSize = 2;
        }));
        using var cts = new CancellationTokenSource();
        IEnumerable<(string, TimeSpan)> Items()
        {
            yield return ("one", TimeSpan.Zero);
            yield return ("two", TimeSpan.Zero);
            yield return ("uncommitted", TimeSpan.Zero);
            cts.Cancel();
            yield return ("cancelled", TimeSpan.Zero);
        }

        var queue = Queue(host);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => queue.EnqueueBatchAsync(Items(), cts.Token));
        Assert.Equal(2, await queue.GetDelayingCountAsync());
        Assert.Equal(2, await Db.HashLengthAsync(Keys.PayloadsHash));
    }

    private sealed class MutablePayload
    {
        public string Text { get; set; } = "";
        public MutablePayload? Cycle { get; set; }
    }

    private sealed class MutatingHandler(ConcurrentQueue<string> received) : IDelayMessageHandler<MutablePayload>
    {
        public Task HandleAsync(DelayMessage<MutablePayload> message, CancellationToken ct)
        {
            received.Enqueue(message.Payload.Text);
            if (message.RetryCount > 0) return Task.CompletedTask;
            message.Payload.Text = "mutated";
            message.Payload.Cycle = message.Payload;
            throw new InvalidOperationException();
        }
    }
}
