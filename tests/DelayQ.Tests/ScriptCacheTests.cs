using System.Collections.Concurrent;
using StackExchange.Redis;
using Xunit;

namespace DelayQ.Tests;

[Trait("Category", "ScriptCache")]
public sealed class ScriptCacheTests : RedisTest
{
    [RedisFact("ScriptCache")]
    public async Task CacheClearedDuringHandler_RecoversEnqueueAndCompletionWithoutRedelivery()
    {
        var nonce = Environment.GetEnvironmentVariable("DELAYQ_TEST_NONCE");
        Assert.True(Guid.TryParseExact(nonce, "N", out _));
        var port = Environment.GetEnvironmentVariable("DELAYQ_TEST_REDIS_PORT");
        // A separate connection leaves the worker's local script cache warm.
        using var control = await ConnectionMultiplexer.ConnectAsync($"127.0.0.1:{port},allowAdmin=true");
        var entered = Signal();
        var release = Signal();
        var seen = new ConcurrentQueue<string>();
        var host = Consumer(async (message, ct) =>
        {
            seen.Enqueue(message.MessageId);
            if (message.MessageId != "held") return;
            entered.TrySetResult();
            await release.Task.WaitAsync(ct);
        }, o => o.MaxConcurrency = 1);
        await host.StartAsync();
        var queue = Queue(host);
        await queue.EnqueueAsync("work", TimeSpan.Zero, "warm");
        await UntilAsync(async () => !await Db.HashExistsAsync(Keys.PayloadsHash, "warm"));
        await queue.EnqueueAsync("work", TimeSpan.Zero, "held");
        await entered.Task.WaitAsync(Timeout);
        try
        {
            Assert.Equal(nonce, (string?)await control.GetDatabase().StringGetAsync("delayq:disposable"));
            await control.GetServer("127.0.0.1", int.Parse(port!)).ScriptFlushAsync();
            await queue.EnqueueAsync("work", TimeSpan.Zero, "after");
        }
        finally { release.TrySetResult(); }
        await UntilAsync(async () => await Db.HashLengthAsync(Keys.PayloadsHash) == 0);
        await StopAndDisposeAsync(host);
        Assert.Equal(["warm", "held", "after"], seen.ToArray());
        Assert.Equal(0, await Db.HashLengthAsync(Keys.InFlightHash));
        Assert.Equal(0, (await Db.StreamPendingAsync(Keys.ReadyStream, Group)).PendingMessageCount);
        Assert.Equal(0, await Db.StreamLengthAsync(Keys.ReadyStream));
        Assert.Equal(0, await Db.StreamLengthAsync(Keys.DeadLetterStream));
    }
}
