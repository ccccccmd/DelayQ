using DelayQ.Internal;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using StackExchange.Redis;
using Xunit;

namespace DelayQ.Tests;

// Only tests/run-redis.ps1 -Permissions provisions this account in an isolated container.
[Trait("Category", "RestrictedRedis")]
public sealed class RestrictedRedisTests : RedisTest
{
    private static Task<ConnectionMultiplexer> ConnectRestrictedAsync(string user = "delayq-test")
    {
        var port = Environment.GetEnvironmentVariable("DELAYQ_TEST_REDIS_PORT");
        var password = Environment.GetEnvironmentVariable("DELAYQ_TEST_ACL_PASSWORD");
        Assert.NotNull(password);
        return ConnectionMultiplexer.ConnectAsync($"127.0.0.1:{port},user={user},password={password}");
    }

    [RedisFact("Permissions")]
    public async Task EvalOnlyUser_CanConsumeWithScriptCacheDisabled()
    {
        using var restricted = await ConnectRestrictedAsync("delayq-eval");
        var calls = 0;
        var host = HostWith(services =>
        {
            services.AddSingleton<Func<DelayMessage<string>, CancellationToken, Task>>((_, _) =>
            {
                Interlocked.Increment(ref calls);
                return Task.CompletedTask;
            });
            services.AddDelayQueue<string, Handler>(restricted, o =>
            {
                Configure(o);
                o.UseScriptCache = false;
            });
        });
        await host.StartAsync();
        foreach (var id in new[] { "first", "second" })
        {
            await Queue(host).EnqueueAsync("work", TimeSpan.Zero, id);
            await UntilAsync(async () => !await Db.HashExistsAsync(Keys.PayloadsHash, id));
        }
        await StopAndDisposeAsync(host);
        Assert.Equal(2, calls);
        Assert.Equal(0, (await Db.StreamPendingAsync(Keys.ReadyStream, Group)).PendingMessageCount);
        Assert.Equal(0, await Db.HashLengthAsync(Keys.InFlightHash));
    }

    [RedisFact("Permissions")]
    public async Task ReplayWithoutDeletePermission_LeavesOnlyTheDeadLetter()
    {
        using var restricted = await ConnectRestrictedAsync();
        var options = new DelayQueueOptions { QueueName = Name };
        Configure(options);
        var admin = new DelayQueueProducer<string>(restricted, options);
        const string json = """
            {"messageId":"id","payload":"order","enqueuedAt":"2025-01-01T00:00:00Z","executeAt":"2025-01-01T00:00:00Z","retryCount":1}
            """;
        var id = await Db.StreamAddAsync(Keys.DeadLetterStream, [new("msgId", "id"), new("payload", json)]);
        var error = await Assert.ThrowsAsync<RedisServerException>(() => admin.ReplayAsync(id.ToString()));
        Assert.Contains("DELAYQ_PERMISSION", error.Message);
        Assert.Contains("XDEL", error.Message);
        Assert.Equal(id, Assert.Single(await Db.StreamRangeAsync(Keys.DeadLetterStream)).Id);
        Assert.Equal(0, await Db.SortedSetLengthAsync(Keys.DelayZSet));
        Assert.Equal(0, await Db.HashLengthAsync(Keys.PayloadsHash));
    }

    [RedisFact("Permissions")]
    public async Task MissingDeletePermission_PreventsBusinessSideEffects()
    {
        using var restricted = await ConnectRestrictedAsync();
        var calls = 0;
        var host = HostWith(services =>
        {
            services.AddSingleton<Func<DelayMessage<string>, CancellationToken, Task>>((_, _) =>
            {
                Interlocked.Increment(ref calls);
                throw new InvalidOperationException();
            });
            services.AddDelayQueue<string, Handler>(restricted, o =>
            {
                Configure(o);
                o.MaxRetries = 0;
            });
        });
        await Queue(host).EnqueueAsync("order", TimeSpan.Zero, "id");
        var worker = host.Services.GetServices<IHostedService>().OfType<DelayQueueService<string>>().Single();
        await worker.StartAsync(default);
        var error = await Assert.ThrowsAsync<RedisServerException>(() => worker.ExecuteTask!.WaitAsync(Timeout));
        Assert.Contains("DELAYQ_PERMISSION", error.Message);
        Assert.Contains("XDEL", error.Message);
        Assert.Equal(0, calls);
        Assert.Equal(1, (await Db.StreamPendingAsync(Keys.ReadyStream, Group)).PendingMessageCount);
        Assert.Equal(0, await Db.StreamLengthAsync(Keys.DeadLetterStream));
        Assert.True(await Db.HashExistsAsync(Keys.PayloadsHash, "id"));
        Assert.Equal(1, (int)await Db.HashGetAsync(Keys.InFlightHash, "n:id"));
    }

    [RedisFact("Permissions")]
    public async Task PermissionLostBeforeCommit_DoesNotAppendOrAcknowledge()
    {
        using var restricted = await ConnectRestrictedAsync();
        await Queue(Producer()).EnqueueAsync("work", DateTimeOffset.UnixEpoch, "id");
        await Scanner().ScanOnceAsync();
        await Db.StreamCreateConsumerGroupAsync(Keys.ReadyStream, Group, "0-0");
        var entry = Assert.Single(await Db.StreamReadGroupAsync(Keys.ReadyStream, Group, "worker", ">", 1));
        var error = await Assert.ThrowsAsync<RedisServerException>(() =>
            restricted.GetDatabase().ScriptEvaluateAsync(LuaScripts.Finish, new
            {
                readyKey = Keys.ReadyStream, delayKey = Keys.DelayZSet, payloadsKey = Keys.PayloadsHash,
                inFlightKey = Keys.InFlightHash, dlqKey = Keys.DeadLetterStream, group = Group,
                consumer = "worker", entryId = entry.Id, deliveryCount = 1, id = "id", original = entry["payload"],
                outcome = "dead", reason = "failure", updated = "", score = 0, now = DateTimeOffset.UtcNow.ToString("O")
            }, CommandFlags.NoScriptCache));
        Assert.Contains("DELAYQ_PERMISSION", error.Message);
        Assert.Equal(1, (await Db.StreamPendingAsync(Keys.ReadyStream, Group)).PendingMessageCount);
        Assert.Equal(0, await Db.StreamLengthAsync(Keys.DeadLetterStream));
        Assert.Equal(entry["payload"], await Db.HashGetAsync(Keys.PayloadsHash, "id"));
        Assert.Equal(1, (int)await Db.HashGetAsync(Keys.InFlightHash, "n:id"));
    }
}
