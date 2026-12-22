using DelayQ.Internal;
using StackExchange.Redis;
using Xunit;

namespace DelayQ.Tests;

public sealed class AdminTests : RedisTest
{
    [RedisFact]
    public async Task Replay_IsBlockedWhileAnOlderVersionOfTheSameIdIsStillRunning()
        => await CheckConcurrentReplayAsync(legacy: false, pending: false);

    [RedisFact]
    public async Task Replay_ProtectsPreviouslyUnindexedReadyEntryFromAnOlderWorker()
        => await CheckConcurrentReplayAsync(legacy: true, pending: false);

    [RedisFact]
    public async Task Replay_ProtectsPreviouslyUnindexedPendingEntryFromAnOlderWorker()
        => await CheckConcurrentReplayAsync(legacy: true, pending: true);

    private async Task CheckConcurrentReplayAsync(bool legacy, bool pending)
    {
        var entered = Signal();
        var release = Signal();
        var host = Consumer(async (message, ct) =>
        {
            if (message.Payload == "new") throw new InvalidOperationException();
            entered.TrySetResult();
            await release.Task.WaitAsync(ct);
        }, o => o.MaxRetries = 0);
        var queue = Queue(host);
        var admin = Admin(host);
        if (legacy)
        {
            const string json = """
                {"messageId":"same","payload":"old","enqueuedAt":"2025-01-01T00:00:00Z","executeAt":"2025-01-01T00:00:00Z","retryCount":0}
                """;
            await Db.HashSetAsync(Keys.PayloadsHash, "same", json);
            var entryId = await Db.StreamAddAsync(Keys.ReadyStream, [new("msgId", "same"), new("payload", json)]);
            if (pending)
            {
                await Db.StreamCreateConsumerGroupAsync(Keys.ReadyStream, Group, "0-0");
                await Db.StreamReadGroupAsync(Keys.ReadyStream, Group, "old-worker", ">", 1);
                await Db.ExecuteAsync("XCLAIM", Keys.ReadyStream, Group, "old-worker", 0, entryId, "IDLE", 600000, "JUSTID");
            }
        }
        else await queue.EnqueueAsync("old", TimeSpan.Zero, "same");
        await host.StartAsync();
        await entered.Task.WaitAsync(Timeout);
        await queue.EnqueueAsync("new", TimeSpan.Zero, "same");
        await UntilAsync(async () => await queue.GetDeadLetterCountAsync() == 1);
        var entry = Assert.Single(await admin.GetDeadLettersAsync());
        Assert.False(await Db.HashExistsAsync(Keys.PayloadsHash, "same"));
        Assert.False(await admin.ReplayAsync(entry.EntryId, TimeSpan.FromHours(1)));
        Assert.Equal(1, await queue.GetDeadLetterCountAsync());
        release.TrySetResult();
        await UntilAsync(async () => await Db.StreamLengthAsync(Keys.ReadyStream) == 0);
        Assert.True(await admin.ReplayAsync(entry.EntryId, TimeSpan.FromHours(1)));
        Assert.Equal(0, await queue.GetDeadLetterCountAsync());
        Assert.Equal(1, await queue.GetDelayingCountAsync());
        Assert.False(await Db.KeyExistsAsync(Keys.InFlightHash));
    }

    [RedisFact]
    public async Task UnreadCursor_SurvivesConcurrentRemovalWithoutCountingNewArrivals()
    {
        var ids = new List<RedisValue>();
        for (var i = 0; i < 25; i++)
            ids.Add(await Db.StreamAddAsync(Keys.ReadyStream, "payload", "large"));
        RedisValue cursor = ids[0];
        RedisValue upper = "+";
        long total = 0;
        for (var pass = 0; pass < 6; pass++)
        {
            var page = (RedisResult[])(await Db.ScriptEvaluateAsync(LuaScripts.CountUnread, new
            {
                readyKey = Keys.ReadyStream, cursor, upper, maxBytes = 1
            }, CommandFlags.NoScriptCache))!;
            total += (long)page[0];
            if (page.Length == 1) break;
            cursor = (RedisValue)page[1];
            upper = (RedisValue)page[2];
            Assert.Equal(ids[^1], upper);
            await Db.StreamDeleteAsync(Keys.ReadyStream, [cursor]);
            await Db.StreamAddAsync(Keys.ReadyStream, "payload", "new arrival");
        }
        Assert.Equal(24, total);
    }

    [RedisFact]
    public async Task UnreadCount_ExcludesOldAcknowledgedRecordsAndPending_EvenAcrossPages()
    {
        var host = Producer();
        var queue = Queue(host);
        var admin = Admin(host);
        await Db.StreamCreateConsumerGroupAsync(Keys.ReadyStream, Group, "0-0", createStream: true);
        var first = await Db.StreamAddAsync(Keys.ReadyStream, "msgId", "old-ack");
        await Db.StreamAddAsync(Keys.ReadyStream, "msgId", "pending");
        await Db.StreamReadGroupAsync(Keys.ReadyStream, Group, "old", ">", 2);
        await Db.StreamAcknowledgeAsync(Keys.ReadyStream, Group, first); // Preserve the old Stream record.
        await Task.WhenAll(Enumerable.Range(0, 450).Select(n => Db.StreamAddAsync(Keys.ReadyStream, "msgId", n)));
        await queue.EnqueueAsync("future", TimeSpan.FromDays(1));
        await queue.EnqueueAsync("overdue", TimeSpan.FromSeconds(-2));
        await Db.StreamAddAsync(Keys.DeadLetterStream, "reason", "old");

        var stats = await admin.GetStatisticsAsync();
        Assert.Equal(450, stats.ReadyCount);
        Assert.Equal(450, await queue.GetReadyCountAsync());
        Assert.Equal(1, stats.PendingCount);
        Assert.True(stats.OldestPendingEntryAge >= TimeSpan.Zero);
        Assert.Equal(2, stats.ScheduledCount);
        Assert.Equal(1, stats.OverdueCount);
        Assert.Equal(1, stats.DeadLetterCount);
        Assert.True(stats.ScheduleLag >= TimeSpan.FromSeconds(2));
    }

    [RedisFact]
    public async Task ManualReplay_StartsFreshInstance_WithoutReplacingLiveMessages()
    {
        var host = Consumer((_, _) => throw new InvalidOperationException(), o => o.MaxRetries = 0);
        var queue = Queue(host);
        var admin = Admin(host);
        await host.StartAsync();
        await queue.EnqueueAsync("first", TimeSpan.Zero, "same");
        await UntilAsync(async () => await queue.GetDeadLetterCountAsync() == 1);
        var dead = Assert.Single(await admin.GetDeadLettersAsync());
        Assert.NotNull(dead.FailedAt);
        await queue.EnqueueAsync("newer", TimeSpan.FromHours(1), "same");
        Assert.False(await admin.ReplayAsync(dead.EntryId));
        Assert.Equal(1, await queue.GetDeadLetterCountAsync());
        Assert.True(await queue.CancelAsync("same"));

        var outcomes = await Task.WhenAll(Enumerable.Range(0, 5)
            .Select(_ => admin.ReplayAsync(dead.EntryId, TimeSpan.FromHours(1))));
        Assert.Single(outcomes, success => success);
        Assert.Equal(1, await queue.GetDelayingCountAsync());
        Assert.Equal(0, await queue.GetDeadLetterCountAsync());
        var replayed = (await Db.HashGetAsync(Keys.PayloadsHash, "same")).ToString();
        Assert.Contains("\"first\"", replayed);
        Assert.Contains("\"retryCount\":0", replayed);
        Assert.NotEqual(dead.PayloadJson, replayed);
        Assert.False(await admin.ReplayAsync(dead.EntryId));
    }

    [RedisFact]
    public async Task DeadLetterPaging_UsesExclusiveCursor_AndDeletesOnlySelectedEntry()
    {
        var host = Producer();
        var admin = Admin(host);
        for (var i = 0; i < 4; i++)
            await Db.StreamAddAsync(Keys.DeadLetterStream, "msgId", i);
        var firstPage = await admin.GetDeadLettersAsync(2);
        var secondPage = await admin.GetDeadLettersAsync(2, firstPage[^1].EntryId);
        Assert.Equal(["0", "1", "2", "3"], firstPage.Concat(secondPage).Select(x => x.MessageId));
        Assert.True(await admin.DeleteDeadLetterAsync(firstPage[0].EntryId));
        Assert.False(await admin.DeleteDeadLetterAsync(firstPage[0].EntryId));
        Assert.Equal(3, await Queue(host).GetDeadLetterCountAsync());
    }

    [RedisFact]
    public async Task DataWithoutDeliveryId_FromEarlierClients_IsStillProcessed()
    {
        string? observedId = "uninitialized";
        var host = Consumer((m, _) =>
        {
            observedId = m.DeliveryId;
            return Task.CompletedTask;
        });
        const string json = """
            {"messageId":"legacy","payload":"v1","enqueuedAt":"2025-01-01T00:00:00Z","executeAt":"2025-01-01T00:00:00Z","retryCount":0}
            """;
        await Db.HashSetAsync(Keys.PayloadsHash, "legacy", json);
        await Db.SortedSetAddAsync(Keys.DelayZSet, "legacy", 0);
        await host.StartAsync();
        await UntilAsync(async () => !await Db.HashExistsAsync(Keys.PayloadsHash, "legacy"));
        Assert.Null(observedId);
        Assert.Equal(0, await Queue(host).GetDeadLetterCountAsync());
    }
}
