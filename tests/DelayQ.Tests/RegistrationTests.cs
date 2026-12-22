using System.Collections.Concurrent;
using DelayQ.Internal;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using StackExchange.Redis;
using Xunit;

namespace DelayQ.Tests;

public sealed class RegistrationTests : RedisTest
{
    private sealed class Tracker
    {
        public ConcurrentQueue<(string Queue, string Content, Guid Scope)> Seen { get; } = new();
    }

    private sealed class ScopeMarker
    {
        public Guid Id { get; } = Guid.NewGuid();
    }

    private sealed class First(Tracker tracker, ScopeMarker marker) : IDelayMessageHandler<string>
    {
        public Task HandleAsync(DelayMessage<string> message, CancellationToken ct)
        {
            tracker.Seen.Enqueue(("first", message.Payload, marker.Id));
            return Task.CompletedTask;
        }
    }

    private sealed class Second(Tracker tracker, ScopeMarker marker) : IDelayMessageHandler<string>
    {
        public Task HandleAsync(DelayMessage<string> message, CancellationToken ct)
        {
            tracker.Seen.Enqueue(("second", message.Payload, marker.Id));
            return Task.CompletedTask;
        }
    }

    private sealed class Decorator(First inner, Tracker tracker, ScopeMarker marker) : IDelayMessageHandler<string>
    {
        public Task HandleAsync(DelayMessage<string> message, CancellationToken ct)
        {
            tracker.Seen.Enqueue(("audit", message.Payload, marker.Id));
            return inner.HandleAsync(message, ct);
        }
    }

    [RedisFact]
    public async Task EarlierProducerCannotRedirectTheConfiguredQueue()
    {
        var host = HostWith(services =>
        {
            services.AddSingleton<IDelayQueue<string>>(_ => throw new InvalidOperationException("old registration"));
            services.AddDelayQueueProducer<string>(Configure);
        });
        var queue = Queue(host);
        Assert.Same(host.Services.GetRequiredKeyedService<IDelayQueue<string>>(Name), queue);
        await queue.EnqueueAsync("test", TimeSpan.Zero, "id");
        Assert.True(await Db.HashExistsAsync(Keys.PayloadsHash, "id"));
    }

    [RedisFact]
    public async Task EarlierUnkeyedHandler_DoesNotOverrideTheConfiguredConsumer()
    {
        var tracker = new Tracker();
        var host = HostWith(services =>
        {
            services.AddSingleton(tracker);
            services.AddScoped<ScopeMarker>();
            services.AddScoped<IDelayMessageHandler<string>, Second>();
            services.AddDelayQueue<string, First>(Configure);
        });
        await Queue(host).EnqueueAsync("order", TimeSpan.Zero);
        await host.StartAsync();
        await UntilAsync(async () => await Db.HashLengthAsync(Keys.PayloadsHash) == 0);
        Assert.Equal("first", Assert.Single(tracker.Seen).Queue);
    }

    [RedisFact]
    public async Task SingleConsumer_StillRunsThroughAnUnkeyedHandlerDecorator()
    {
        var tracker = new Tracker();
        var host = HostWith(services =>
        {
            services.AddSingleton(tracker);
            services.AddScoped<ScopeMarker>();
            services.AddDelayQueue<string, First>(Configure);
            services.AddScoped<IDelayMessageHandler<string>, Decorator>();
        });
        await Queue(host).EnqueueAsync("order", TimeSpan.Zero);
        await host.StartAsync();
        await UntilAsync(async () => await Db.HashLengthAsync(Keys.PayloadsHash) == 0);
        Assert.Equal(["audit", "first"], tracker.Seen.Select(s => s.Queue).ToArray());
        Assert.Single(tracker.Seen.Select(s => s.Scope).Distinct());
    }

    [RedisFact]
    public void InvalidExplicitConnectionRegistration_LeavesServiceCollectionUnchanged()
    {
        var services = new ServiceCollection();
        Assert.ThrowsAny<ArgumentException>(() =>
            services.AddDelayQueue<string, First>(Redis, o => o.QueueName = ""));
        Assert.Empty(services);
    }

    [RedisFact]
    public async Task SamePayloadType_TwoQueues_HaveIndependentWorkersAndScopes()
    {
        var tracker = new Tracker();
        var second = Name + "-second";
        var secondKeys = TrackKeys(new DelayQueueOptions { QueueName = second });
        var host = HostWith(services =>
        {
            services.AddSingleton(tracker);
            services.AddScoped<ScopeMarker>();
            services.AddDelayQueue<string, First>(Configure);
            services.AddDelayQueue<string, Second>(o =>
            {
                Configure(o);
                o.QueueName = second;
            });
        });
        Assert.Throws<InvalidOperationException>(() => Queue(host));
        Assert.Throws<InvalidOperationException>(() => Admin(host));
        Assert.Equal(2, host.Services.GetServices<IHostedService>().OfType<DelayQueueService<string>>().Count());
        var a = host.Services.GetRequiredKeyedService<IDelayQueue<string>>(Name);
        var b = host.Services.GetRequiredKeyedService<IDelayQueue<string>>(second);
        await a.EnqueueAsync("A", TimeSpan.Zero, "common");
        await a.EnqueueAsync("A", TimeSpan.Zero);
        await b.EnqueueAsync("B", TimeSpan.Zero, "common");
        await host.StartAsync();
        await UntilAsync(async () => await Db.HashLengthAsync(Keys.PayloadsHash) == 0 &&
            await Db.HashLengthAsync(secondKeys.PayloadsHash) == 0);
        Assert.Equal(2, tracker.Seen.Count(s => s is ("first", "A", _)));
        Assert.Single(tracker.Seen, s => s is ("second", "B", _));
        Assert.Equal(3, tracker.Seen.Select(s => s.Scope).Distinct().Count());
    }

    [RedisFact]
    public async Task SharedDefaultsAndPerQueueRetryOverridesRemainIndependent()
    {
        var second = Name + "-no-retry";
        TrackKeys(new DelayQueueOptions { QueueName = second });
        var seen = new ConcurrentQueue<(string Payload, int Attempt)>();
        var host = HostWith(services =>
        {
            services.AddSingleton<Func<DelayMessage<string>, CancellationToken, Task>>((message, _) =>
            {
                seen.Enqueue((message.Payload, message.RetryCount));
                throw new InvalidOperationException("test failure");
            });
            services.AddDelayQ(q =>
            {
                q.MaxRetries = 1;
                q.ConfigureDefaults(Configure);
                q.AddQueue<string, Handler>();
                q.AddQueue<string, Handler>(o =>
                {
                    o.QueueName = second;
                    o.MaxRetries = 0;
                });
            });
        });
        var services = host.Services;
        Assert.Same(Redis, services.GetRequiredService<IConnectionMultiplexer>());
        var a = services.GetRequiredKeyedService<IDelayQueue<string>>(Name);
        var b = services.GetRequiredKeyedService<IDelayQueue<string>>(second);
        await a.EnqueueAsync("A", TimeSpan.Zero, "same-id");
        await b.EnqueueAsync("B", TimeSpan.Zero, "same-id");
        await host.StartAsync();
        await UntilAsync(async () => await a.GetDeadLetterCountAsync() == 1 && await b.GetDeadLetterCountAsync() == 1);
        Assert.Equal([("A", 0), ("A", 1), ("B", 0)], seen.OrderBy(x => x.Payload).ToArray());
    }

    [RedisFact]
    public async Task SplitBatchRegistrationsOnlyStartWorkersOnTheConsumerHost()
    {
        var producer = HostWith(services => services.AddDelayQ(q => q.AddProducer<string>(Configure)));
        var tracker = new Tracker();
        var consumer = HostWith(services =>
        {
            services.AddSingleton(tracker);
            services.AddScoped<ScopeMarker>();
            services.AddDelayQ(q => q.AddConsumer<string, First>(Configure));
        });

        Assert.Empty(producer.Services.GetServices<IHostedService>());
        Assert.Null(consumer.Services.GetService<IDelayQueue<string>>());
        Assert.NotNull(Admin(consumer));
        await Queue(producer).EnqueueAsync("order", TimeSpan.Zero);
        await consumer.StartAsync();
        await UntilAsync(async () => await Db.HashLengthAsync(Keys.PayloadsHash) == 0);
        Assert.Equal("order", Assert.Single(tracker.Seen).Content);
    }

    [RedisFact]
    public async Task UseRedisSharesOnePrivateConnectionAcrossProducersAndWorkers()
    {
        var port = Environment.GetEnvironmentVariable("DELAYQ_TEST_REDIS_PORT");
        var second = Name + "-other";
        var otherKeys = TrackKeys(new DelayQueueOptions { QueueName = second });
        using var applicationRedis = await ConnectionMultiplexer.ConnectAsync($"127.0.0.1:{port},defaultDatabase=1");
        var tracker = new Tracker();
        object? connectionKey = null;
        var host = HostWith(services =>
        {
            services.AddSingleton<IConnectionMultiplexer>(applicationRedis);
            services.AddSingleton(tracker);
            services.AddScoped<ScopeMarker>();
            services.AddDelayQ(q =>
            {
                q.UseRedis($"127.0.0.1:{port}");
                q.ConfigureDefaults(Configure);
                q.AddQueue<string, First>();
                q.AddQueue<string, Second>(o => o.QueueName = second);
            });
            connectionKey = Assert.Single(services, d =>
                d.IsKeyedService && d.ServiceType == typeof(DelayQBuilder.OwnedRedisConnection)).ServiceKey;
        });

        Assert.Same(applicationRedis, host.Services.GetRequiredService<IConnectionMultiplexer>());
        var a = host.Services.GetRequiredKeyedService<IDelayQueue<string>>(Name);
        var b = host.Services.GetRequiredKeyedService<IDelayQueue<string>>(second);
        Assert.NotNull(connectionKey);
        var owned = host.Services.GetRequiredKeyedService<DelayQBuilder.OwnedRedisConnection>(connectionKey).Connection;
        Assert.True(owned.IsConnected);
        await a.EnqueueAsync("A", TimeSpan.Zero);
        await b.EnqueueAsync("B", TimeSpan.Zero);
        Assert.Equal(1, await Db.SortedSetLengthAsync(Keys.DelayZSet));
        Assert.Equal(1, await Db.SortedSetLengthAsync(otherKeys.DelayZSet));
        await host.StartAsync();
        await UntilAsync(async () => await Db.HashLengthAsync(Keys.PayloadsHash) == 0 &&
            await Db.HashLengthAsync(otherKeys.PayloadsHash) == 0);
        Assert.Single(tracker.Seen, x => x is ("first", "A", _));
        Assert.Single(tracker.Seen, x => x is ("second", "B", _));
        await StopAndDisposeAsync(host);
        Assert.False(owned.IsConnected);
        Assert.True(applicationRedis.IsConnected);
    }

    [RedisFact]
    public async Task PrivateConnectionsAreIsolatedByBatchAndProviderAndOnlyTheOwnerDisposesThem()
    {
        var port = Environment.GetEnvironmentVariable("DELAYQ_TEST_REDIS_PORT");
        var services = new ServiceCollection();
        services.AddSingleton(Redis);
        services.AddKeyedSingleton("application", Redis);
        var routes = new[] { (Name, 0), (Name + "-legacy", 0), (Name + "-first", 1), (Name + "-second", 2) };
        services.AddDelayQ(q => q.AddProducer<string>(Configure));
        services.AddDelayQueueProducer<string>(o => o.QueueName = Name + "-legacy");
        foreach (var (name, database) in routes.Skip(2))
        {
            services.AddDelayQ(q =>
            {
                q.UseRedis($"127.0.0.1:{port},defaultDatabase={database}");
                q.AddProducer<string>(o => o.QueueName = name);
            });
        }

        var keys = services.Where(d => d.ServiceType == typeof(DelayQBuilder.OwnedRedisConnection))
            .Select(d => d.ServiceKey).ToArray();
        Assert.Equal(2, keys.Distinct().Count());
        IConnectionMultiplexer[] Connections(IServiceProvider sp) => keys.Select(key =>
            sp.GetRequiredKeyedService<DelayQBuilder.OwnedRedisConnection>(key).Connection).ToArray();

        IConnectionMultiplexer[] first;
        IConnectionMultiplexer[] second;
        await using (var other = services.BuildServiceProvider(validateScopes: true))
        {
            second = Connections(other);
            using (var provider = services.BuildServiceProvider(validateScopes: true))
            {
                Assert.Same(Redis, provider.GetRequiredService<IConnectionMultiplexer>());
                Assert.Same(Redis, provider.GetRequiredKeyedService<IConnectionMultiplexer>("application"));
                Assert.All(provider.GetKeyedServices<IConnectionMultiplexer>(KeyedService.AnyKey),
                    connection => Assert.Same(Redis, connection));
                foreach (var (name, database) in routes)
                {
                    var queue = provider.GetRequiredKeyedService<IDelayQueue<string>>(name);
                    Assert.Same(queue, provider.GetRequiredKeyedService<IDelayQueueAdmin<string>>(name));
                    var id = await queue.EnqueueAsync("value", TimeSpan.FromMinutes(1));
                    try
                    {
                        var payloads = new RedisKeyHelper(new DelayQueueOptions { QueueName = name }).PayloadsHash;
                        Assert.True(await Redis.GetDatabase(database).HashExistsAsync(payloads, id));
                    }
                    finally { await queue.CancelAsync(id); }
                }
                first = Connections(provider);
                Assert.Equal(4, first.Concat(second).Distinct().Count());
                Assert.All(first, connection => Assert.True(connection.IsConnected));
            }
            Assert.All(first, connection => Assert.False(connection.IsConnected));
            Assert.All(second, connection => Assert.True(connection.IsConnected));
            var active = other.GetRequiredKeyedService<IDelayQueue<string>>(Name + "-first");
            var idAfterDispose = await active.EnqueueAsync("still active", TimeSpan.FromMinutes(1));
            Assert.True(await active.CancelAsync(idAfterDispose));
        }
        Assert.All(second, connection => Assert.False(connection.IsConnected));
        Assert.True(Redis.IsConnected);
    }

    [RedisFact]
    public async Task ExplicitRedis_UsesSpecifiedConnectionDespitePriorRegistration()
    {
        var port = Environment.GetEnvironmentVariable("DELAYQ_TEST_REDIS_PORT");
        using var second = await ConnectionMultiplexer.ConnectAsync($"127.0.0.1:{port},defaultDatabase=1");
        var db = second.GetDatabase();
        var host = HostWith(services =>
        {
            services.AddSingleton(new Tracker());
            services.AddScoped<ScopeMarker>();
            services.AddDelayQueue<string, First>(second, Configure);
        });
        try
        {
            await Queue(host).EnqueueAsync("other database", TimeSpan.Zero, "id");
            Assert.True(await db.HashExistsAsync(Keys.PayloadsHash, "id"));
            Assert.False(await Db.KeyExistsAsync(Keys.PayloadsHash));
            await host.StartAsync();
            await UntilAsync(async () => !await db.HashExistsAsync(Keys.PayloadsHash, "id"));
        }
        finally
        {
            await host.StopAsync().WaitAsync(Timeout);
            await db.KeyDeleteAsync([Keys.PayloadsHash, Keys.InFlightHash, Keys.DelayZSet, Keys.ReadyStream, Keys.DeadLetterStream]);
        }
    }

    [RedisFact]
    public async Task HashTaggedQueue_UsesOneSlotAcrossAllOperations()
    {
        RedisKeyHelper keys = null!;
        var host = Consumer((_, _) => throw new InvalidOperationException(), o =>
        {
            o.UseClusterHashTag = true;
            o.KeyPrefix = "custom:prod";
            o.MaxRetries = 1;
            keys = TrackKeys(o);
        });
        var all = new[] { keys.ReadyStream, keys.DelayZSet, keys.PayloadsHash, keys.InFlightHash, keys.DeadLetterStream };
        Assert.Single(all.Select(Redis.GetHashSlot).Distinct());
        Assert.Equal($"custom:prod:{{{Name}}}:delay", keys.DelayZSet.ToString());
        var queue = Queue(host);
        await queue.EnqueueAsync("cancel", TimeSpan.FromMinutes(1), "old");
        Assert.True(await queue.CancelAsync("old"));
        await host.StartAsync();
        await queue.EnqueueAsync("fail", TimeSpan.Zero, "id");
        await UntilAsync(async () => await queue.GetDeadLetterCountAsync() == 1);
        var admin = Admin(host);
        var dead = Assert.Single(await admin.GetDeadLettersAsync());
        Assert.True(await admin.ReplayAsync(dead.EntryId, TimeSpan.FromMinutes(1)));
        Assert.True(await queue.CancelAsync("id"));
        Assert.Equal(0, (await admin.GetStatisticsAsync()).PendingCount);
    }

    [RedisFact]
    public async Task OptionsAreCaptured_WhenRegistered()
    {
        DelayQueueOptions? captured = null;
        var host = HostWith(s => s.AddDelayQueueProducer<string>(o =>
        {
            Configure(o);
            captured = o;
        }));
        captured!.QueueName += "-mutated";
        captured.JsonOptions.PropertyNamingPolicy = null;
        await Queue(host).EnqueueAsync("capture", TimeSpan.Zero, "id");
        var json = await Db.HashGetAsync(Keys.PayloadsHash, "id");
        Assert.Contains("\"messageId\"", json.ToString());
    }
}
