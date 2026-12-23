using System.Collections.Concurrent;
using DelayQ.Internal;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using Xunit;

namespace DelayQ.Tests;

public sealed class RecoveryTests : RedisTest
{
    private async Task<StreamEntry[]> SeedPendingAsync(int count)
    {
        var producer = Queue(Producer());
        for (var i = 0; i < count; i++)
            await producer.EnqueueAsync($"payload-{i}", DateTimeOffset.UnixEpoch, $"id-{i}");
        await Scanner().ScanOnceAsync();
        await Db.StreamCreateConsumerGroupAsync(Keys.ReadyStream, Group, "0-0");
        return await Db.StreamReadGroupAsync(Keys.ReadyStream, Group, "abandoned", ">", count);
    }

    private Task MarkIdleAsync(RedisValue entryId) => Db.ExecuteAsync("XCLAIM",
        Keys.ReadyStream, Group, "abandoned", 0, entryId, "IDLE", 600000, "JUSTID");

    private Task<StreamPendingMessageInfo[]> PendingAsync() =>
        Db.StreamPendingMessagesAsync(Keys.ReadyStream, Group, 20, RedisValue.Null, "-", "+");

    [RedisFact]
    public async Task BatchHandoff_ExcludesStolenAndTrimmedEntriesWithoutRemovingTheirPendingRecords()
    {
        var entries = await SeedPendingAsync(3);
        await Db.StreamClaimAsync(Keys.ReadyStream, Group, "other", 0, [entries[1].Id]);
        await Db.StreamDeleteAsync(Keys.ReadyStream, [entries[2].Id]);
        var accepted = (RedisValue[])(await Db.ScriptEvaluateAsync(LuaScripts.AcceptRead, new
        {
            readyKey = Keys.ReadyStream, inFlightKey = Keys.InFlightHash, payloadsKey = Keys.PayloadsHash,
            group = Group, reader = "abandoned", consumer = "worker",
            ids = string.Join(',', entries.Select(e => e.Id.ToString()))
        }))!;
        Assert.Equal(entries[0].Id, Assert.Single(accepted));
        var pending = await PendingAsync();
        Assert.Equal(["worker", "other", "abandoned"], pending.Select(p => p.ConsumerName.ToString()).ToArray());
        Assert.Equal([1, 2, 1], pending.Select(p => p.DeliveryCount).ToArray());
    }

    private sealed class FrozenClock : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => DateTimeOffset.UnixEpoch;
    }

    private sealed class ElapsedClock : TimeProvider
    {
        public long Ticks { get; set; }
        public override long TimestampFrequency => TimeSpan.TicksPerSecond;
        public override long GetTimestamp() => Ticks;
    }

    [RedisFact]
    public async Task DelayedClaim_RechecksOwnershipBeforeStartingTheHandler()
    {
        var entry = Assert.Single(await SeedPendingAsync(1));
        await MarkIdleAsync(entry.Id);
        var clock = new ElapsedClock();
        var options = new DelayQueueOptions { QueueName = Name, TimeProvider = clock };
        Configure(options);
        options.MaxConcurrency = 1;
        var calls = 0;
        using var worker = new ConsumerWorker<string>(Db, options, Keys, new Handler((_, _) =>
        {
            calls++;
            return Task.CompletedTask;
        }), NullLogger.Instance);
        using var timeout = new CancellationTokenSource(Timeout);
        await worker.ReadOnceAsync(timeout.Token);
        Assert.Equal(worker.Name, Assert.Single(await PendingAsync()).ConsumerName);
        // Simulate a pause between receiving the reply and running business code.
        clock.Ticks += options.PelClaimAfter.Ticks;
        await Db.StreamClaimAsync(Keys.ReadyStream, Group, "replacement", 0, [entry.Id]);
        await worker.ProcessOnceAsync(timeout.Token);
        Assert.Equal(0, calls);
        Assert.Equal("replacement", Assert.Single(await PendingAsync()).ConsumerName);
        Assert.Equal(1, await Db.HashLengthAsync(Keys.PayloadsHash));
    }

    [RedisFact]
    public async Task ClaimInterval_UsesElapsedTimeEvenIfUtcStopsAdvancing()
    {
        var entry = Assert.Single(await SeedPendingAsync(1));
        var options = new DelayQueueOptions { QueueName = Name, TimeProvider = new FrozenClock() };
        Configure(options);
        options.PelClaimAfter = TimeSpan.FromMinutes(2);
        using var worker = new ConsumerWorker<string>(Db, options, Keys, new Handler((_, _) => Task.CompletedTask),
            NullLogger.Instance);
        using var timeout = new CancellationTokenSource(Timeout);
        await worker.ReadOnceAsync(timeout.Token);
        Assert.Equal("abandoned", Assert.Single(await PendingAsync()).ConsumerName);
        await MarkIdleAsync(entry.Id);
        await Task.Delay(options.PelClaimInterval);
        await worker.ReadOnceAsync(timeout.Token);
        Assert.Equal(worker.Name, Assert.Single(await PendingAsync()).ConsumerName);
        await worker.ProcessOnceAsync(timeout.Token);
        Assert.Empty(await PendingAsync());
    }

    private sealed class BlockMissingEntryLog(TaskCompletionSource entered, ManualResetEventSlim release) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            entered.TrySetResult();
            release.Wait(Timeout + Timeout);
        }
    }

    [RedisFact]
    public async Task SlowClaimInTheSamePage_DoesNotHoldBackOtherSuccessfulClaims()
    {
        var entries = await SeedPendingAsync(2);
        foreach (var entry in entries) await MarkIdleAsync(entry.Id);
        await Db.StreamDeleteAsync(Keys.ReadyStream, [entries[1].Id]);
        var options = new DelayQueueOptions { QueueName = Name };
        Configure(options);
        var blocked = Signal();
        using var release = new ManualResetEventSlim();
        var seen = new ConcurrentQueue<string>();
        using var worker = new ConsumerWorker<string>(Db, options, Keys, new Handler((message, _) =>
        {
            seen.Enqueue(message.MessageId);
            return Task.CompletedTask;
        }), new BlockMissingEntryLog(blocked, release));
        using var timeout = new CancellationTokenSource(Timeout + Timeout);
        var processing = worker.ProcessOnceAsync(timeout.Token);
        var read = Task.Run(() => worker.ReadOnceAsync(timeout.Token));
        try
        {
            await blocked.Task.WaitAsync(Timeout);
            await processing.WaitAsync(Timeout);
            Assert.Equal(["id-0"], seen.ToArray());
            Assert.Empty(await PendingAsync());
        }
        finally
        {
            release.Set();
            await read.WaitAsync(Timeout);
            await processing.WaitAsync(Timeout);
        }
    }

    [RedisFact]
    public async Task BlockedShutdownCallback_CannotLetAnotherHandlerConfirmDuringStop()
    {
        await SeedPendingAsync(2);
        foreach (var entry in await PendingAsync()) await MarkIdleAsync(entry.MessageId);
        var options = new DelayQueueOptions { QueueName = Name };
        Configure(options);
        var entered = Signal();
        var finish = Signal();
        var blocked = Signal();
        using var release = new ManualResetEventSlim();
        var calls = 0;
        using var worker = new ConsumerWorker<string>(Db, options, Keys, new Handler(async (_, ct) =>
        {
            if (Interlocked.Increment(ref calls) == 1)
            {
                entered.TrySetResult();
                await finish.Task;
                return;
            }
            using var registration = ct.Register(() =>
            {
                blocked.TrySetResult();
                release.Wait(Timeout + Timeout);
            });
            await finish.Task;
        }), NullLogger.Instance);
        using var stop = new CancellationTokenSource(Timeout + Timeout);
        await worker.ReadOnceAsync(stop.Token);
        var first = worker.ProcessOnceAsync(stop.Token);
        await entered.Task.WaitAsync(Timeout);
        var second = worker.ProcessOnceAsync(stop.Token);
        var stopping = stop.CancelAsync();
        try
        {
            await blocked.Task.WaitAsync(Timeout);
            finish.TrySetResult();
            await first.WaitAsync(Timeout);
            Assert.Equal(2, (await PendingAsync()).Length);
        }
        finally
        {
            release.Set();
            finish.TrySetResult();
            await stopping.WaitAsync(Timeout);
            try { await second.WaitAsync(Timeout); }
            catch (OperationCanceledException) when (stop.IsCancellationRequested) { }
        }
        Assert.Equal(2, (await PendingAsync()).Length);
    }

    [RedisFact]
    public async Task RecoverySharesOneSlotWithNewWorkAndRechecksCachedCandidates()
    {
        var entries = await SeedPendingAsync(6);
        foreach (var entry in entries) await MarkIdleAsync(entry.Id);
        var seen = new ConcurrentQueue<string>();
        var entered = Signal();
        var release = Signal();
        var host = Consumer(async (message, ct) =>
        {
            seen.Enqueue(message.MessageId);
            if (message.MessageId != "id-0") return;
            entered.TrySetResult();
            await release.Task.WaitAsync(ct);
        }, o =>
        {
            o.MaxConcurrency = 1;
            o.ConsumeBatchSize = 1000;
            o.PelClaimAfter = TimeSpan.FromMinutes(2);
        });
        await Queue(host).EnqueueAsync("fresh", DateTimeOffset.UnixEpoch, "new");
        await Scanner().ScanOnceAsync();
        await host.StartAsync();
        await entered.Task.WaitAsync(Timeout);
        // A replica renewed this record while this worker still had its ID cached.
        await Db.StreamClaimAsync(Keys.ReadyStream, Group, "other", 0, [entries[1].Id]);
        release.TrySetResult();
        await UntilAsync(async () => await Db.HashLengthAsync(Keys.PayloadsHash) == 1);
        Assert.Equal(["id-0", "new", "id-2", "id-3", "id-4", "id-5"], seen.ToArray());
        var remaining = Assert.Single(await PendingAsync());
        Assert.Equal(entries[1].Id, remaining.MessageId);
        Assert.Equal("other", remaining.ConsumerName);
    }

    [RedisFact]
    public async Task ActiveFirstPage_DoesNotHideAbandonedLaterEntry()
    {
        var entries = await SeedPendingAsync(5);
        await MarkIdleAsync(entries[^1].Id);
        var seen = new ConcurrentQueue<string>();
        var host = Consumer((msg, _) =>
        {
            seen.Enqueue(msg.Payload);
            return Task.CompletedTask;
        }, o =>
        {
            o.ConsumeBatchSize = 1;
            o.MaxConcurrency = 1;
            o.PelClaimAfter = TimeSpan.FromMinutes(2);
        });
        await host.StartAsync();
        await UntilAsync(async () => (await PendingAsync()).Length == 4);
        Assert.Equal(["payload-4"], seen.ToArray());
        Assert.All(await PendingAsync(), p => Assert.Equal("abandoned", p.ConsumerName.ToString()));
        Assert.Equal(0, await Queue(host).GetReadyCountAsync());
    }

    [RedisFact]
    public async Task StopDuringHandler_LeavesPending_AndNextHostProcessesIt()
    {
        var started = Signal();
        var first = Consumer(async (_, ct) =>
        {
            started.TrySetResult();
            await Task.Delay(System.Threading.Timeout.Infinite, ct);
        });
        var queue = Queue(first);
        await first.StartAsync();
        await queue.EnqueueAsync("unfinished", TimeSpan.Zero, "id");
        await started.Task.WaitAsync(Timeout);
        await first.StopAsync().WaitAsync(Timeout);
        var stale = Assert.Single(await PendingAsync());
        Assert.Equal(0, await queue.GetDeadLetterCountAsync());
        Assert.Equal(0, await queue.GetDelayingCountAsync());

        await MarkIdleAsync(stale.MessageId);
        var seen = new ConcurrentQueue<DelayMessage<string>>();
        var second = Consumer((msg, _) =>
        {
            seen.Enqueue(msg);
            return Task.CompletedTask;
        });
        await second.StartAsync();
        await UntilAsync(async () => (await PendingAsync()).Length == 0);
        var recovered = Assert.Single(seen);
        Assert.Equal("unfinished", recovered.Payload);
        Assert.Equal(0, recovered.RetryCount);
        Assert.Equal(0, await Db.StreamLengthAsync(Keys.ReadyStream));
    }

    [RedisFact]
    public async Task TwoHosts_LongHandler_RenewsOnlyActiveEntries_WithoutExcessPrefetch()
    {
        var release = Signal();
        var started = new ConcurrentQueue<string>();
        async Task Hold(DelayMessage<string> msg, CancellationToken ct)
        {
            started.Enqueue(msg.MessageId);
            await release.Task.WaitAsync(ct);
        }

        static void Options(DelayQueueOptions o)
        {
            o.ConsumerName = "replica";
            o.MaxConcurrency = 1;
            o.ConsumeBatchSize = 20;
            o.PelClaimAfter = TimeSpan.FromMilliseconds(600);
        }

        var a = Consumer(Hold, Options);
        var b = Consumer(Hold, Options);
        await Queue(a).EnqueueBatchAsync(Enumerable.Range(0, 8).Select(i => (i.ToString(), TimeSpan.Zero)));
        await Task.WhenAll(a.StartAsync(), b.StartAsync());
        await UntilAsync(() => Task.FromResult(started.Count >= 2));
        await Task.Delay(1500); // More than two complete lease periods.
        var pending = await PendingAsync();
        Assert.Equal(2, pending.Length);
        Assert.Equal(2, pending.Select(p => p.ConsumerName).Distinct().Count());
        Assert.All(pending, p =>
        {
            Assert.True(p.IdleTimeInMilliseconds < 600);
            Assert.Equal(1, p.DeliveryCount);
        });
        Assert.Equal(6, await Queue(a).GetReadyCountAsync());
        release.TrySetResult();
        await UntilAsync(async () => await Db.HashLengthAsync(Keys.PayloadsHash) == 0);
        Assert.Equal(8, started.Count);
        Assert.Equal(8, started.Distinct().Count());
    }

    [RedisFact]
    public async Task LateOwner_CannotRenewOrCommitAfterTakeover()
        => await VerifyTakeoverAsync(returnToOldOwner: false);

    [RedisFact]
    public async Task ReclaimedBySameOwner_DifferentDeliveryCount_RejectsOldCompletion()
        => await VerifyTakeoverAsync(returnToOldOwner: true);

    private async Task VerifyTakeoverAsync(bool returnToOldOwner)
    {
        var release = Signal();
        var started = Signal();
        var after = Signal();
        var host = Consumer(async (message, ct) =>
        {
            if (message.Payload == "after")
            {
                after.TrySetResult();
                return;
            }
            started.TrySetResult();
            await release.Task.WaitAsync(ct);
            throw new InvalidOperationException("late failure");
        }, o =>
        {
            o.MaxConcurrency = 1;
            // Let the old handler reach Finish before renewal could cancel its token.
            o.PelClaimAfter = TimeSpan.FromMinutes(3);
        });
        await host.StartAsync();
        var queue = Queue(host);
        await queue.EnqueueAsync("before", TimeSpan.Zero, "key");
        await started.Task.WaitAsync(Timeout);
        var original = await Db.HashGetAsync(Keys.PayloadsHash, "key");
        var entry = Assert.Single(await PendingAsync());
        await Db.StreamClaimAsync(Keys.ReadyStream, Group, "replacement", 0, [entry.MessageId]);
        if (returnToOldOwner)
            await Db.StreamClaimAsync(Keys.ReadyStream, Group, entry.ConsumerName, 0, [entry.MessageId]);

        await queue.EnqueueAsync("after", TimeSpan.Zero, "barrier");
        release.TrySetResult();
        await after.Task.WaitAsync(Timeout);
        await UntilAsync(async () => !await Db.HashExistsAsync(Keys.PayloadsHash, "barrier"));
        var remaining = Assert.Single(await PendingAsync());
        Assert.Equal(returnToOldOwner ? entry.ConsumerName : "replacement", remaining.ConsumerName);
        Assert.Equal(returnToOldOwner ? 3 : 2, remaining.DeliveryCount);
        Assert.Equal(original, await Db.HashGetAsync(Keys.PayloadsHash, "key"));
        Assert.Equal(0, await queue.GetDelayingCountAsync());
        Assert.Equal(0, await queue.GetDeadLetterCountAsync());
    }

    [RedisFact]
    public async Task RedisConnectionInterrupted_WorkerCanStillProcessNewMessages()
    {
        var first = Signal();
        var second = Signal();
        var interrupted = Signal();
        var restored = Signal();
        var host = Consumer((m, _) =>
        {
            (m.Payload == "first" ? first : second).TrySetResult();
            return Task.CompletedTask;
        });
        await host.StartAsync();
        var queue = Queue(host);
        await queue.EnqueueAsync("first", TimeSpan.Zero);
        await first.Task.WaitAsync(Timeout);
        await UntilAsync(async () => await Db.HashLengthAsync(Keys.PayloadsHash) == 0);

        Redis.ConnectionFailed += (_, _) => interrupted.TrySetResult();
        Redis.ConnectionRestored += (_, _) => restored.TrySetResult();
        var port = Environment.GetEnvironmentVariable("DELAYQ_TEST_REDIS_PORT");
        using var control = await ConnectionMultiplexer.ConnectAsync($"127.0.0.1:{port},allowAdmin=true");
        // Target only this test's own connection, never the whole Redis service.
        var myConnectionId = (long)await Db.ExecuteAsync("CLIENT", "ID");
        Assert.Equal(1, (long)await control.GetDatabase().ExecuteAsync("CLIENT", "KILL", "ID", myConnectionId));
        await interrupted.Task.WaitAsync(Timeout);
        await restored.Task.WaitAsync(Timeout);
        await queue.EnqueueAsync("second", TimeSpan.Zero);
        await second.Task.WaitAsync(Timeout);
        await UntilAsync(async () => await Db.HashLengthAsync(Keys.PayloadsHash) == 0);
    }

    [RedisFact]
    public async Task GroupRemovedAfterStart_IsRecreatedAndEarlierUnreadEntriesAreDelivered()
    {
        var received = Signal();
        var host = Consumer((_, _) =>
        {
            received.TrySetResult();
            return Task.CompletedTask;
        });
        await host.StartAsync();
        await UntilAsync(async () => await Db.KeyExistsAsync(Keys.ReadyStream));
        Assert.True(await Db.StreamDeleteConsumerGroupAsync(Keys.ReadyStream, Group));
        await Queue(host).EnqueueAsync("after", TimeSpan.Zero);
        await received.Task.WaitAsync(Timeout);
        await UntilAsync(async () => (await PendingAsync()).Length == 0);
    }

    [RedisFact]
    public async Task DeletingGroupDuringActiveHandler_DoesNotStopRenewalOrConfirmTheOrphan()
    {
        var started = Signal();
        var release = Signal();
        var cancelled = Signal();
        var calls = 0;
        var host = Consumer(async (_, ct) =>
        {
            if (Interlocked.Increment(ref calls) != 1) return;
            using var registration = ct.Register(() => cancelled.TrySetResult());
            started.TrySetResult();
            await release.Task;
        }, o => o.MaxConcurrency = 1);
        var queue = Queue(host);
        try
        {
            await host.StartAsync();
            await queue.EnqueueAsync("while-active", TimeSpan.Zero, "id");
            await started.Task.WaitAsync(Timeout);
            Assert.True(await Db.StreamDeleteConsumerGroupAsync(Keys.ReadyStream, Group));
            await cancelled.Task.WaitAsync(Timeout);
            Assert.True(await Db.HashExistsAsync(Keys.PayloadsHash, "id"));
        }
        finally
        {
            release.TrySetResult();
        }
        await UntilAsync(async () => !await Db.HashExistsAsync(Keys.PayloadsHash, "id"));
        Assert.Equal(2, calls);
        Assert.Equal(0, await queue.GetDeadLetterCountAsync());
        Assert.Equal(0, await Db.StreamLengthAsync(Keys.ReadyStream));
    }

    [RedisFact]
    public async Task LostOwnership_CancelsOnlyTheOriginalHandler()
    {
        var entered = Signal();
        var cancelled = Signal();
        var after = Signal();
        var host = Consumer(async (message, ct) =>
        {
            if (message.Payload == "after")
            {
                after.TrySetResult();
                return;
            }
            entered.TrySetResult();
            try { await Task.Delay(System.Threading.Timeout.Infinite, ct); }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                cancelled.TrySetResult();
                throw;
            }
        }, o =>
        {
            o.MaxConcurrency = 1;
            o.PelClaimInterval = TimeSpan.FromMinutes(1);
        });
        await host.StartAsync();
        await Queue(host).EnqueueAsync("original", TimeSpan.Zero);
        await entered.Task.WaitAsync(Timeout);
        var entry = Assert.Single(await PendingAsync());
        await Db.StreamClaimAsync(Keys.ReadyStream, Group, "replacement", 0, [entry.MessageId]);
        await cancelled.Task.WaitAsync(Timeout);
        await Queue(host).EnqueueAsync("after", TimeSpan.Zero);
        await after.Task.WaitAsync(Timeout);
        await UntilAsync(async () => (await PendingAsync()).Length == 1);
        Assert.Equal("replacement", Assert.Single(await PendingAsync()).ConsumerName);
        Assert.Equal(0, await Queue(host).GetDeadLetterCountAsync());
    }

    [RedisFact]
    public async Task BlockingCancellationCallback_DoesNotDelayOtherLeaseRenewals()
    {
        var bothStarted = Signal();
        var cancelling = Signal();
        var release = Signal();
        using var gate = new ManualResetEventSlim();
        var entered = 0;
        var host = Consumer(async (message, ct) =>
        {
            using var registration = ct.Register(() =>
            {
                if (message.MessageId != "lost") return;
                cancelling.TrySetResult();
                gate.Wait(Timeout);
            });
            if (Interlocked.Increment(ref entered) == 2) bothStarted.TrySetResult();
            await release.Task;
        }, o => o.PelClaimInterval = TimeSpan.FromMinutes(1));
        var queue = Queue(host);
        try
        {
            await queue.EnqueueAsync("one", TimeSpan.Zero, "lost");
            await queue.EnqueueAsync("two", TimeSpan.Zero, "active");
            await host.StartAsync();
            await bothStarted.Task.WaitAsync(Timeout);
            var entries = await Db.StreamRangeAsync(Keys.ReadyStream);
            var lost = Assert.Single(entries, e => e["msgId"] == "lost");
            await Db.StreamClaimAsync(Keys.ReadyStream, Group, "replacement", 0, [lost.Id]);
            await cancelling.Task.WaitAsync(Timeout);
            await Task.Delay(1250); // More than two complete leases while the callback is blocked.
            var healthy = Assert.Single(await PendingAsync(), p => p.MessageId != lost.Id);
            Assert.True(healthy.IdleTimeInMilliseconds < 600);
            Assert.Equal(1, healthy.DeliveryCount);
        }
        finally
        {
            gate.Set();
            release.TrySetResult();
        }
        await UntilAsync(async () => !await Db.HashExistsAsync(Keys.PayloadsHash, "active"));
        Assert.True(await Db.HashExistsAsync(Keys.PayloadsHash, "lost"));
    }

    [RedisFact]
    public async Task ConcurrentGroupRecreation_CannotReuseAnActiveHandlersOwnership()
    {
        var entered = Signal();
        var release = Signal();
        var calls = 0;
        var host = Consumer(async (_, _) =>
        {
            if (Interlocked.Increment(ref calls) != 1) return;
            entered.TrySetResult();
            // Simulate business code that cannot be interrupted.
            await release.Task;
        });
        try
        {
            await host.StartAsync();
            await Queue(host).EnqueueAsync("work", TimeSpan.Zero);
            await entered.Task.WaitAsync(Timeout);
            var before = Assert.Single(await PendingAsync());
            // No other Redis command can observe a NOGROUP error between these two operations.
            await Db.ScriptEvaluateAsync("""
                redis.call('XGROUP', 'DESTROY', KEYS[1], ARGV[1])
                return redis.call('XGROUP', 'CREATE', KEYS[1], ARGV[1], '0-0')
                """, [Keys.ReadyStream], [Group]);
            await UntilAsync(async () => (await PendingAsync()).Length == 1);
            var after = Assert.Single(await PendingAsync());
            Assert.Equal(before.MessageId, after.MessageId);
            Assert.NotEqual(before.ConsumerName, after.ConsumerName);
        }
        finally
        {
            release.TrySetResult();
        }
        await UntilAsync(async () => await Db.StreamLengthAsync(Keys.ReadyStream) == 0);
        Assert.Equal(2, calls);
    }

    [RedisFact]
    public async Task TrimmedPendingRecord_FailedQuarantinePreservesPendingForAnotherHost()
    {
        var entry = Assert.Single(await SeedPendingAsync(1));
        await MarkIdleAsync(entry.Id);
        await Db.StreamDeleteAsync(Keys.ReadyStream, [entry.Id]);
        await Db.StringSetAsync(Keys.DeadLetterStream, "wrong type");
        var first = Consumer((_, _) => Task.CompletedTask);
        var worker = first.Services.GetServices<IHostedService>().OfType<DelayQueueService<string>>().Single();
        await worker.StartAsync(default);
        await Assert.ThrowsAsync<RedisServerException>(() => worker.ExecuteTask!.WaitAsync(Timeout));
        Assert.Equal(entry.Id, Assert.Single(await PendingAsync()).MessageId);

        await Db.KeyDeleteAsync(Keys.DeadLetterStream);
        var second = Consumer((_, _) => Task.CompletedTask);
        await second.StartAsync();
        await UntilAsync(async () => await Queue(second).GetDeadLetterCountAsync() == 1);
        Assert.Empty(await PendingAsync());
        var dead = Assert.Single(await Admin(second).GetDeadLettersAsync());
        Assert.Equal("missing_stream_entry", dead.Reason);
        Assert.Equal(entry.Id.ToString(), dead.SourceEntryId);
        Assert.Equal("id-0", dead.MessageId);
        Assert.Equal(entry["payload"].ToString(), dead.PayloadJson);
        Assert.Equal(0, await Db.HashLengthAsync(Keys.InFlightHash));
        Assert.Equal(0, await Db.HashLengthAsync(Keys.PayloadsHash));
    }

    [RedisFact]
    public async Task TrimmedOldVersion_DoesNotQuarantineOrDeleteNewSchedule()
    {
        var entry = Assert.Single(await SeedPendingAsync(1));
        await MarkIdleAsync(entry.Id);
        await Db.StreamDeleteAsync(Keys.ReadyStream, [entry.Id]);
        var host = Consumer((_, _) => Task.CompletedTask);
        await Queue(host).EnqueueAsync("replacement", TimeSpan.FromHours(1), "id-0");
        var replacement = await Db.HashGetAsync(Keys.PayloadsHash, "id-0");
        await host.StartAsync();
        await UntilAsync(async () => (await PendingAsync()).Length == 0);
        var dead = Assert.Single(await Admin(host).GetDeadLettersAsync());
        Assert.Equal("missing_stream_entry", dead.Reason);
        Assert.Equal("id-0", dead.MessageId);
        Assert.Empty(dead.PayloadJson);
        Assert.Equal(replacement, await Db.HashGetAsync(Keys.PayloadsHash, "id-0"));
        Assert.Equal(1, await Queue(host).GetDelayingCountAsync());
        Assert.Equal(0, await Db.HashLengthAsync(Keys.InFlightHash));
    }

    [RedisFact]
    public async Task TrimDuringActiveHandler_DoesNotSilentlyRemoveThePendingEntryOnRenewal()
    {
        var started = Signal();
        var host = Consumer(async (_, ct) =>
        {
            started.TrySetResult();
            await Task.Delay(System.Threading.Timeout.Infinite, ct);
        });
        await host.StartAsync();
        await Queue(host).EnqueueAsync("original", TimeSpan.Zero);
        await started.Task.WaitAsync(Timeout);
        var entry = Assert.Single(await PendingAsync());
        await Db.StreamDeleteAsync(Keys.ReadyStream, [entry.MessageId]);
        await UntilAsync(async () => await Queue(host).GetDeadLetterCountAsync() == 1);
        Assert.Empty(await PendingAsync());
        var dead = Assert.Single(await Admin(host).GetDeadLettersAsync());
        Assert.Equal(entry.MessageId.ToString(), dead.SourceEntryId);
        Assert.Equal("missing_stream_entry", dead.Reason);
    }

    [RedisFact]
    public async Task TrimmedPendingRecord_DoesNotPreventRecoveryOfValidMessages()
    {
        var entries = await SeedPendingAsync(2);
        await MarkIdleAsync(entries[0].Id);
        await MarkIdleAsync(entries[1].Id);
        await Db.StreamDeleteAsync(Keys.ReadyStream, [entries[0].Id]);
        var seen = new ConcurrentQueue<string>();
        var host = Consumer((msg, _) =>
        {
            seen.Enqueue(msg.Payload);
            return Task.CompletedTask;
        });
        await host.StartAsync();
        await UntilAsync(async () => !await Db.HashExistsAsync(Keys.PayloadsHash, "id-1"));
        Assert.Equal(["payload-1"], seen.ToArray());
        Assert.Empty(await PendingAsync());
        var missing = Assert.Single(await Admin(host).GetDeadLettersAsync());
        Assert.Equal("missing_stream_entry", missing.Reason);
        Assert.Equal(entries[0].Id.ToString(), missing.SourceEntryId);
    }

    [RedisFact]
    public async Task ExtraGroupAfterStartup_PreventsHandlerSideEffectsAndPreservesTheRecord()
    {
        var calls = 0;
        var host = Consumer((_, _) =>
        {
            Interlocked.Increment(ref calls);
            return Task.CompletedTask;
        });
        var queue = Queue(host);
        await queue.EnqueueAsync("work", TimeSpan.Zero, "one");
        var json = await Db.HashGetAsync(Keys.PayloadsHash, "one");
        await Db.SortedSetRemoveAsync(Keys.DelayZSet, "one");
        var worker = host.Services.GetServices<IHostedService>().OfType<DelayQueueService<string>>().Single();
        await worker.StartAsync(default);
        await UntilAsync(async () => await Db.KeyExistsAsync(Keys.ReadyStream));
        await Db.StreamCreateConsumerGroupAsync(Keys.ReadyStream, "other", "0-0");
        await Db.StreamAddAsync(Keys.ReadyStream, [new("msgId", "one"), new("payload", json)]);
        var error = await Assert.ThrowsAsync<RedisServerException>(() => worker.ExecuteTask!.WaitAsync(Timeout));
        Assert.Contains("DELAYQ_GROUP", error.Message);
        Assert.Equal(0, calls);
        Assert.Equal(1, await Db.StreamLengthAsync(Keys.ReadyStream));
        Assert.Equal(json, await Db.HashGetAsync(Keys.PayloadsHash, "one"));
        // A zero delay can round up to the next millisecond. This single scan needs a due message.
        await queue.EnqueueAsync("two", DateTimeOffset.UnixEpoch);
        var scanError = await Assert.ThrowsAsync<RedisServerException>(() => Scanner().ScanOnceAsync());
        Assert.Contains("DELAYQ_GROUP", scanError.Message);
        Assert.Equal(1, await queue.GetDelayingCountAsync());
    }

    [RedisFact]
    public async Task OtherGroupAtStartup_IsRejectedWithoutLosingHistory()
    {
        await Db.StreamCreateConsumerGroupAsync(Keys.ReadyStream, "different", "0-0", createStream: true);
        await Db.StreamAddAsync(Keys.ReadyStream, "payload", "preserve");
        var host = Consumer((_, _) => Task.CompletedTask);
        var worker = host.Services.GetServices<IHostedService>().OfType<DelayQueueService<string>>().Single();
        await worker.StartAsync(default);
        var error = await Assert.ThrowsAsync<RedisServerException>(() => worker.ExecuteTask!.WaitAsync(Timeout));
        Assert.Contains("DELAYQ_GROUP", error.Message);
        Assert.Equal(1, await Db.StreamLengthAsync(Keys.ReadyStream));
        Assert.Equal("different", Assert.Single(await Db.StreamGroupInfoAsync(Keys.ReadyStream)).Name);
    }
}
