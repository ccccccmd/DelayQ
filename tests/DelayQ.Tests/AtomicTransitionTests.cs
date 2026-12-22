using System.Collections.Concurrent;
using DelayQ.Internal;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using Xunit;

namespace DelayQ.Tests;

public sealed class AtomicTransitionTests : RedisTest
{
    private sealed class FrozenClock(DateTimeOffset now) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => now;
    }

    [RedisFact]
    public async Task Scanner_DrainsLargeItemsIndividually_ThenWaitsUntilNextDeadline()
    {
        var now = DateTimeOffset.FromUnixTimeMilliseconds(100000);
        var options = new DelayQueueOptions
        {
            QueueName = Name,
            PollingInterval = TimeSpan.FromSeconds(5),
            TimeProvider = new FrozenClock(now),
            MaxBatchPayloadBytes = 256
        };
        var producer = new DelayQueueProducer<string>(Redis, options);
        var scanner = new ScanWorker(Db, options, Keys, NullLogger.Instance);
        await producer.EnqueueBatchAsync([
            (new string('a', 300), TimeSpan.Zero),
            (new string('b', 300), TimeSpan.Zero),
            ("next", TimeSpan.FromMilliseconds(80))
        ]);
        Assert.Equal((1, TimeSpan.Zero), await scanner.ScanOnceAsync());
        Assert.Equal((1, TimeSpan.FromMilliseconds(80)), await scanner.ScanOnceAsync());
        Assert.Equal(1, await producer.GetDelayingCountAsync());
        Assert.Equal(2, await producer.GetReadyCountAsync());
    }

    [RedisFact]
    public async Task HandoffSplitsLargeReadsWithoutLosingAnOversizedEntry()
    {
        const int total = 70;
        var options = new DelayQueueOptions { QueueName = Name };
        Configure(options);
        options.ConsumeBatchSize = options.MaxConcurrency = total;
        options.MaxBatchPayloadBytes = 32 * 1024;
        var delivered = new ConcurrentBag<string>();
        using var worker = new ConsumerWorker<string>(Db, options, Keys, new Handler((message, _) =>
        {
            delivered.Add(message.Payload);
            return Task.CompletedTask;
        }), NullLogger.Instance);
        await worker.EnsureGroupAsync();
        var producer = Queue(Producer());
        var data = Enumerable.Range(0, total).Select(i => i == 66 ? new string('z', 40000) : i.ToString()).ToArray();
        for (var i = 0; i < data.Length; i++)
            await producer.EnqueueAsync(data[i], DateTimeOffset.UnixEpoch, $"item-{i:D3}");
        Assert.Equal(total, (await Scanner().ScanOnceAsync()).Moved);
        using var timeout = new CancellationTokenSource(Timeout);
        await worker.ReadOnceAsync(timeout.Token);
        Assert.Equal(total, (await Db.StreamPendingAsync(Keys.ReadyStream, Group)).PendingMessageCount);
        await Task.WhenAll(Enumerable.Range(0, total).Select(_ => worker.ProcessOnceAsync(timeout.Token)));
        Assert.Equal(data.Order(), delivered.Order());
        Assert.Equal(0, await Db.HashLengthAsync(Keys.InFlightHash));
        Assert.Equal(0, await Db.HashLengthAsync(Keys.PayloadsHash));
        Assert.Equal(0, await Db.StreamLengthAsync(Keys.ReadyStream));
    }

    [RedisFact]
    public async Task ConcurrentScanners_MoveBacklogOnlyOnce_EvenBeyondOldTrimLimit()
    {
        const int total = 10500;
        var queue = Queue(Producer());
        await queue.EnqueueBatchAsync(Enumerable.Range(0, total).Select(n => (n.ToString(), TimeSpan.FromSeconds(-1))));

        async Task DrainAsync()
        {
            var scanner = Scanner();
            while ((await scanner.ScanOnceAsync()).Moved > 0) { }
        }

        await Task.WhenAll(DrainAsync(), DrainAsync(), DrainAsync());
        Assert.Equal(0, await queue.GetDelayingCountAsync());
        Assert.Equal(total, await queue.GetReadyCountAsync());
        var entries = await Db.StreamRangeAsync(Keys.ReadyStream);
        Assert.Equal(total, entries.Select(e => e["msgId"]).Distinct().Count());
    }

    [RedisFact]
    public async Task FailedStreamWrite_LeavesOriginalScheduleRecoverable()
    {
        var queue = Queue(Producer());
        await queue.EnqueueAsync("original", DateTimeOffset.UnixEpoch, "key");
        var json = await Db.HashGetAsync(Keys.PayloadsHash, "key");
        await Db.StringSetAsync(Keys.ReadyStream, "wrong type");

        var scanner = Scanner();
        await Assert.ThrowsAsync<RedisServerException>(scanner.ScanOnceAsync);
        Assert.Equal(1, await queue.GetDelayingCountAsync());
        Assert.Equal(json, await Db.HashGetAsync(Keys.PayloadsHash, "key"));
        await Assert.ThrowsAsync<RedisServerException>(() => queue.GetReadyCountAsync());

        await Db.KeyDeleteAsync(Keys.ReadyStream);
        Assert.Equal(1, (await scanner.ScanOnceAsync()).Moved);
        var entry = Assert.Single(await Db.StreamRangeAsync(Keys.ReadyStream));
        Assert.Equal(json, entry["payload"]);
    }

    [RedisFact]
    public async Task MissingPayload_EntersDeadLettersAndDoesNotBlockLaterItems()
    {
        var host = Producer();
        await Db.SortedSetAddAsync(Keys.DelayZSet, "missing", 0);
        await Queue(host).EnqueueAsync("valid", DateTimeOffset.UnixEpoch);
        Assert.Equal(2, (await Scanner().ScanOnceAsync()).Moved);

        var dead = Assert.Single(await Admin(host).GetDeadLettersAsync());
        Assert.Equal("missing_payload", dead.Reason);
        Assert.False(await Admin(host).ReplayAsync(dead.EntryId));
        Assert.Equal(0, await Queue(host).GetDelayingCountAsync());
        Assert.Equal(1, await Queue(host).GetReadyCountAsync());
    }

    [RedisFact]
    public async Task FailedDeadLetterWrite_DoesNotAcknowledgeOrDeletePayload()
    {
        await Db.StringSetAsync(Keys.DeadLetterStream, "wrong type");
        var host = Consumer((_, _) => throw new InvalidOperationException(), o => o.MaxRetries = 0);
        await Queue(host).EnqueueAsync("cannot process", TimeSpan.Zero, "key");
        var worker = host.Services.GetServices<IHostedService>().OfType<DelayQueueService<string>>().Single();
        await worker.StartAsync(default);
        await Assert.ThrowsAsync<RedisServerException>(() => worker.ExecuteTask!.WaitAsync(Timeout));

        Assert.True(await Db.HashExistsAsync(Keys.PayloadsHash, "key"));
        Assert.Equal(1, await Db.StreamLengthAsync(Keys.ReadyStream));
        Assert.Equal(1, (await Db.StreamPendingAsync(Keys.ReadyStream, Group)).PendingMessageCount);
        await Assert.ThrowsAsync<RedisServerException>(() => Queue(host).GetDeadLetterCountAsync());
    }

    [RedisFact]
    public async Task OldSuccess_CannotDeleteNewSchedule()
        => await ReplaceWhileRunningAsync(failOld: false, cancelNew: false);

    [RedisFact]
    public async Task OldFailure_CannotReplaceNewSchedule()
        => await ReplaceWhileRunningAsync(failOld: true, cancelNew: false);

    [RedisFact]
    public async Task OldFailure_CannotReviveCancelledReplacement()
        => await ReplaceWhileRunningAsync(failOld: true, cancelNew: true);

    private async Task ReplaceWhileRunningAsync(bool failOld, bool cancelNew)
    {
        var started = Signal();
        var release = Signal();
        var calls = new ConcurrentQueue<string>();
        var host = Consumer(async (msg, ct) =>
        {
            calls.Enqueue(msg.Payload);
            started.TrySetResult();
            await release.Task.WaitAsync(ct);
            if (failOld) throw new InvalidOperationException();
        });
        var queue = Queue(host);
        await host.StartAsync();
        await queue.EnqueueAsync("v1", TimeSpan.Zero, "same");
        await started.Task.WaitAsync(Timeout);
        await queue.EnqueueAsync("v2", TimeSpan.FromHours(1), "same");
        if (cancelNew) Assert.True(await queue.CancelAsync("same"));
        var replacement = await Db.HashGetAsync(Keys.PayloadsHash, "same");
        var score = await Db.SortedSetScoreAsync(Keys.DelayZSet, "same");
        release.TrySetResult();

        await UntilAsync(async () => await Db.StreamLengthAsync(Keys.ReadyStream) == 0);
        Assert.Equal(replacement, await Db.HashGetAsync(Keys.PayloadsHash, "same"));
        Assert.Equal(score, await Db.SortedSetScoreAsync(Keys.DelayZSet, "same"));
        Assert.Equal(cancelNew ? 0 : 1, await queue.GetDelayingCountAsync());
        Assert.Equal(["v1"], calls.ToArray());
        if (failOld)
            Assert.Equal("superseded", Assert.Single(await Admin(host).GetDeadLettersAsync()).Reason);
        else
            Assert.Equal(0, await queue.GetDeadLetterCountAsync());
    }

    [RedisFact]
    public async Task OldFailure_CannotReviveCompletedReplacement()
    {
        var started = Signal();
        var release = Signal();
        var host = Consumer(async (msg, ct) =>
        {
            if (msg.Payload == "v2") return;
            started.TrySetResult();
            await release.Task.WaitAsync(ct);
            throw new InvalidOperationException();
        });
        var queue = Queue(host);
        await host.StartAsync();
        await queue.EnqueueAsync("v1", TimeSpan.Zero, "same");
        await started.Task.WaitAsync(Timeout);
        await queue.EnqueueAsync("v2", TimeSpan.Zero, "same");
        await UntilAsync(async () => !await Db.HashExistsAsync(Keys.PayloadsHash, "same"));
        release.TrySetResult();
        await UntilAsync(async () => await Db.StreamLengthAsync(Keys.ReadyStream) == 0);
        Assert.Equal(0, await queue.GetDelayingCountAsync());
        Assert.Equal("superseded", Assert.Single(await Admin(host).GetDeadLettersAsync()).Reason);
    }

    [RedisFact]
    public async Task NonUtf8MessageId_IsQuarantinedOnceWithItsOriginalBytes()
    {
        var host = Consumer((_, _) => throw new InvalidOperationException());
        RedisValue rawId = new byte[] { 0xff, 0xfe };
        await Db.StreamAddAsync(Keys.ReadyStream, [new("msgId", rawId), new("payload", "{")]);
        await host.StartAsync();
        await UntilAsync(async () => await Queue(host).GetDeadLetterCountAsync() == 1);
        var dead = Assert.Single(await Db.StreamRangeAsync(Keys.DeadLetterStream));
        Assert.Equal(rawId, dead["msgId"]);
        Assert.Equal("deserialization_error", dead["reason"]);
        Assert.Equal(0, await Db.StreamLengthAsync(Keys.ReadyStream));
        Assert.False(await Db.KeyExistsAsync(Keys.InFlightHash));
    }

    [RedisFact]
    public async Task MalformedEnvelope_IsQuarantinedWithoutCallingHandler()
    {
        var calls = 0;
        var host = Consumer((_, _) =>
        {
            Interlocked.Increment(ref calls);
            return Task.CompletedTask;
        });
        foreach (var payload in new[] { "{", "null", "{}" })
        {
            await Db.StreamAddAsync(Keys.ReadyStream, [new("msgId", "broken"), new("payload", payload)]);
        }
        await host.StartAsync();
        await UntilAsync(async () => await Queue(host).GetDeadLetterCountAsync() == 3);
        Assert.Equal(0, calls);
        Assert.All(await Admin(host).GetDeadLettersAsync(), d => Assert.Equal("deserialization_error", d.Reason));
        Assert.Equal(0, await Db.StreamLengthAsync(Keys.ReadyStream));
    }
}
