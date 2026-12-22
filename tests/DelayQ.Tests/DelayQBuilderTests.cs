using System.Text.Json;
using DelayQ.Sample;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using StackExchange.Redis;
using Xunit;

namespace DelayQ.Tests;

public sealed class DelayQBuilderTests
{
    public sealed record Reminder(int Id);
    public sealed record Expiry(int Id);

    public sealed class Notices : IDelayMessageHandler<Reminder>, IDelayMessageHandler<Expiry>
    {
        public Task HandleAsync(DelayMessage<Reminder> message, CancellationToken ct) => Task.CompletedTask;
        public Task HandleAsync(DelayMessage<Expiry> message, CancellationToken ct) => Task.CompletedTask;
    }

    public sealed class OtherExpiry : IDelayMessageHandler<Expiry>
    {
        public Task HandleAsync(DelayMessage<Expiry> message, CancellationToken ct) => Task.CompletedTask;
    }

    public abstract class AbstractHandler : IDelayMessageHandler<Reminder>
    {
        public abstract Task HandleAsync(DelayMessage<Reminder> message, CancellationToken ct);
    }

    public sealed class OpenHandler<T> : IDelayMessageHandler<T>
    {
        public Task HandleAsync(DelayMessage<T> message, CancellationToken ct) => Task.CompletedTask;
    }

    [Fact]
    public void SharedSettingsApplyToEveryQueueBeforeLocalOverrides()
    {
        var settings = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["DelayQ:KeyPrefix"] = "shop",
            ["DelayQ:ConsumerGroup"] = "sales",
            ["DelayQ:PollingInterval"] = "00:00:02"
        }).Build();
        var services = new ServiceCollection();
        DelayQueueOptions? first = null;
        DelayQueueOptions? second = null;
        var result = services.AddDelayQ(q =>
        {
            q.AddQueue<Reminder, Notices>(o =>
            {
                first = o;
                o.QueueName = "legacy-reminders";
                o.MaxConcurrency = 1;
                o.MaxRetries = 0;
                o.JsonOptions.PropertyNameCaseInsensitive = false;
            });
            q.AddQueue<Expiry, OtherExpiry>(o => second = o);
            q.MaxConcurrency = 4;
            q.MaxRetries = 5;
            q.ConfigureDefaults(o => settings.GetSection("DelayQ").Bind(o));
        });

        Assert.Same(services, result);
        Assert.NotNull(first);
        Assert.NotNull(second);
        Assert.Equal("legacy-reminders", first.QueueName);
        Assert.Equal(1, first.MaxConcurrency);
        Assert.Equal(0, first.MaxRetries);
        Assert.Equal(nameof(Expiry), second.QueueName);
        Assert.Equal(4, second.MaxConcurrency);
        Assert.Equal(5, second.MaxRetries);
        Assert.True(second.JsonOptions.PropertyNameCaseInsensitive);
        Assert.All(new[] { first, second }, o =>
        {
            Assert.Equal("shop", o.KeyPrefix);
            Assert.Equal("sales", o.ConsumerGroup);
            Assert.Equal(TimeSpan.FromSeconds(2), o.PollingInterval);
        });
    }

    [Fact]
    public void SampleBindsJsonDefaultsAndOverridesBeforeExplicitCallbacksAndKeepsExistingNames()
    {
        using var source = new MemoryStream("""
            {
              "DelayQ": {
                "Defaults": { "ConsumerGroup": "orders", "MaxConcurrency": 2, "MaxRetries": 3 },
                "Queues": { "reminder": { "QueueName": "existing", "MaxConcurrency": 4, "MaxRetries": 0 } }
              }
            }
            """u8.ToArray());
        var settings = new QueueSettings(new ConfigurationBuilder().AddJsonStream(source).Build());
        var services = new ServiceCollection();
        var observed = new Dictionary<string, DelayQueueOptions>();
        services.AddDelayQ(q =>
        {
            q.MaxConcurrency = 8;
            q.ConfigureDefaults(settings.Apply);
            q.ConfigureDefaults(o => observed.Add(o.QueueName, o));
            q.AddConsumer<Expiry, OtherExpiry>(o => o.MaxConcurrency++);
            q.AddHandlersFromAssemblyContaining<Notices>();
        });
        settings.ValidateMatches();
        Assert.Equal(4, observed["existing"].MaxConcurrency);
        Assert.Equal(0, observed["existing"].MaxRetries);
        Assert.Equal(3, observed[nameof(Expiry)].MaxConcurrency);
        Assert.Equal(3, observed[nameof(Expiry)].MaxRetries);
        Assert.All(observed.Values, o => Assert.Equal("orders", o.ConsumerGroup));
        using var provider = services.BuildServiceProvider(validateScopes: true);
        using var scope = provider.CreateScope();
        Assert.NotNull(scope.ServiceProvider.GetRequiredKeyedService<IDelayMessageHandler<Reminder>>("existing"));
        Assert.Null(scope.ServiceProvider.GetKeyedService<IDelayMessageHandler<Reminder>>(nameof(Reminder)));
    }

    [Theory]
    [InlineData("Defaults:MaxRetires", "MaxRetires")]
    [InlineData("Queues:Reminder:QueueNmae", "QueueNmae")]
    [InlineData("Queues:Renamed:QueueName", "Renamed")]
    [InlineData("Queue:Reminder:QueueName", "DelayQ:Queue")]
    [InlineData("Queues", "DelayQ:Queues")]
    [InlineData("Queues:Reminder", "DelayQ:Queues:Reminder")]
    [InlineData("Defaults", "DelayQ:Defaults")]
    public void SampleDetectsUnknownOrMalformedSettingsBeforeHostStartup(string key, string expected)
    {
        var config = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["DelayQ:Defaults:MaxConcurrency"] = "2",
            ["DelayQ:" + key] = "invalid"
        }).Build();
        var error = Assert.Throws<InvalidOperationException>(() =>
        {
            var settings = new QueueSettings(config);
            new ServiceCollection().AddDelayQ(q =>
            {
                q.ConfigureDefaults(settings.Apply);
                q.AddProducer<Reminder>();
            });
            settings.ValidateMatches();
        });
        Assert.Contains(expected, error.Message);
    }

    [Fact]
    public void LocalJsonOverridesDoNotMutateSharedApplicationSettingsOrLaterQueues()
    {
        var shared = new JsonSerializerOptions(JsonSerializerDefaults.Web);
        var services = new ServiceCollection();
        services.AddDelayQ(q =>
        {
            q.ConfigureDefaults(o => o.JsonOptions = shared);
            q.AddQueue<Reminder, Notices>(o =>
            {
                o.JsonOptions.PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower;
                o.JsonOptions.PropertyNameCaseInsensitive = false;
            });
            q.AddProducer<Expiry>(o =>
            {
                Assert.Same(JsonNamingPolicy.CamelCase, o.JsonOptions.PropertyNamingPolicy);
                Assert.True(o.JsonOptions.PropertyNameCaseInsensitive);
            });
        });

        Assert.Same(JsonNamingPolicy.CamelCase, shared.PropertyNamingPolicy);
        Assert.True(shared.PropertyNameCaseInsensitive);
    }

    [Fact]
    public void LaterDefaultsCanCustomizeReadOnlyJsonSettingsBeforeFinalValidation()
    {
        var services = new ServiceCollection();
        services.AddDelayQ(q =>
        {
            q.ConfigureDefaults(o =>
            {
                o.JsonOptions = JsonSerializerOptions.Default;
                o.MaxConcurrency = 0;
            });
            q.ConfigureDefaults(o => o.JsonOptions.WriteIndented = true);
            q.AddConsumer<Reminder, Notices>(o =>
            {
                Assert.True(o.JsonOptions.WriteIndented);
                o.MaxConcurrency = 2;
            });
        });
        Assert.False(JsonSerializerOptions.Default.WriteIndented);
    }

    [Fact]
    public void ContravariantCallbacksApplyInOrderForAllRoles()
    {
        var values = new List<int>();
        Action<object> common = o => ((DelayQueueOptions)o).MaxRetries = 7;
        Action<object> local = o => values.Add(((DelayQueueOptions)o).MaxRetries);
        new ServiceCollection().AddDelayQ(q =>
        {
            q.ConfigureDefaults(common);
            q.ConfigureDefaults(o => o.MaxRetries++);
            q.AddProducer<int>(local);
            q.AddConsumer<Expiry, OtherExpiry>(local);
            q.AddQueue<Reminder, Notices>(local);
        });
        Assert.Equal([8, 8, 8], values);
    }

    [Fact]
    public void CallbacksCannotChangeTheBatchAfterConfiguration()
    {
        Action<DelayQBuilder>[] mutations =
        [
            q => q.MaxConcurrency = 7,
            q => q.MaxRetries = 0,
            q => q.UseRedis("127.0.0.1:1"),
            q => q.ConfigureDefaults(o => o.KeyPrefix = "late"),
            q => q.AddProducer<int>(),
            q => q.AddConsumer<Reminder, Notices>(),
            q => q.AddQueue<Expiry, OtherExpiry>(),
            q => q.AddHandlersFromAssemblyContaining<Notices>()
        ];
        var services = new ServiceCollection();
        foreach (var mutate in mutations)
        {
            Assert.Throws<InvalidOperationException>(() => services.AddDelayQ(q =>
            {
                q.AddProducer<string>();
                q.AddQueue<Reminder, Notices>(_ => mutate(q));
            }));
            Assert.Empty(services);
        }
        Assert.Throws<InvalidOperationException>(() => services.AddDelayQ(q =>
        {
            q.ConfigureDefaults(_ => q.MaxRetries++);
            q.AddProducer<string>();
        }));
        Assert.Empty(services);

        DelayQBuilder? captured = null;
        services.AddDelayQ(q =>
        {
            captured = q;
            q.AddProducer<string>();
        });
        Assert.NotNull(captured);
        Assert.Throws<InvalidOperationException>(() => captured.AddProducer<int>());
    }

    [Fact]
    public void OneHundredNamedQueuesRegisterLazilyWithOneConnection()
    {
        var services = new ServiceCollection();
        services.AddDelayQ(q =>
        {
            q.UseRedis("127.0.0.1:1");
            foreach (var i in Enumerable.Range(0, 100))
                q.AddQueue<Reminder, Notices>(o => o.QueueName = $"reminder-{i}");
        });

        var redis = Assert.Single(services, d => d.ServiceType == typeof(DelayQBuilder.OwnedRedisConnection));
        Assert.Equal(ServiceLifetime.Singleton, redis.Lifetime);
        Assert.DoesNotContain(services, d => d.ServiceType == typeof(IConnectionMultiplexer));
        Assert.Equal(100, services.Count(d => d.ServiceType == typeof(IHostedService)));
        using var provider = services.BuildServiceProvider(validateScopes: true);
        using var scope = provider.CreateScope();
        var sp = scope.ServiceProvider;
        Assert.Empty(sp.GetKeyedServices<IConnectionMultiplexer>(KeyedService.AnyKey));
        Assert.Throws<InvalidOperationException>(() => sp.GetRequiredService<IDelayMessageHandler<Reminder>>());
        foreach (var i in Enumerable.Range(0, 100))
            Assert.NotNull(sp.GetRequiredKeyedService<IDelayMessageHandler<Reminder>>($"reminder-{i}"));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ScanningRespectsExplicitQueuesInEitherOrderAndDeduplicatesScans(bool explicitFirst)
    {
        var services = new ServiceCollection();
        services.AddDelayQ(q =>
        {
            void Override() => q.AddConsumer<Expiry, OtherExpiry>(o => o.QueueName = "existing");
            if (explicitFirst) Override();
            q.AddHandlersFromAssemblyContaining<Notices>();
            q.AddHandlersFromAssemblyContaining<DelayQBuilderTests>();
            if (!explicitFirst) Override();
        });

        Assert.Equal(2, services.Count(d => d.ServiceType == typeof(IHostedService)));
        Assert.DoesNotContain(services, d => d.ServiceType == typeof(IDelayQueue<Expiry>));
        using var provider = services.BuildServiceProvider(validateScopes: true);
        using var scope = provider.CreateScope();
        var sp = scope.ServiceProvider;
        Assert.NotNull(sp.GetRequiredKeyedService<IDelayMessageHandler<Reminder>>(nameof(Reminder)));
        Assert.NotNull(sp.GetRequiredKeyedService<IDelayMessageHandler<Expiry>>("existing"));
        Assert.Null(sp.GetKeyedService<IDelayMessageHandler<Expiry>>(nameof(Expiry)));
    }

    [Fact]
    public void ExplicitProducerRemainsProducerOnlyEvenWhenHandlersExist()
    {
        var services = new ServiceCollection();
        services.AddDelayQ(q =>
        {
            q.AddProducer<Expiry>();
            q.AddHandlersFromAssemblyContaining<Notices>();
        });
        Assert.Single(services, d => d.ServiceType == typeof(IHostedService));
        Assert.Contains(services, d => d.ServiceType == typeof(IDelayQueue<Expiry>));
        Assert.DoesNotContain(services, d => d.ServiceType == typeof(IDelayMessageHandler<Expiry>));
        Assert.DoesNotContain(services, d => d.ServiceType == typeof(IConnectionMultiplexer));
    }

    [Fact]
    public void AmbiguousScanReportsTheMessageAndLeavesNoRegistrations()
    {
        var services = new ServiceCollection();
        var error = Assert.Throws<InvalidOperationException>(() =>
            services.AddDelayQ(q => q.AddHandlersFromAssemblyContaining<Notices>()));
        Assert.Contains(nameof(Expiry), error.Message);
        Assert.Contains(nameof(Notices), error.Message);
        Assert.Contains(nameof(OtherExpiry), error.Message);
        Assert.Empty(services);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ScanningCannotAccidentallyAddAWorkerToAnEarlierProducer(bool legacy)
    {
        var services = new ServiceCollection();
        if (legacy)
            services.AddDelayQueueProducer<Reminder>(o => o.QueueName = "existing");
        else
            services.AddDelayQ(q => q.AddProducer<Reminder>(o => o.QueueName = "existing"));
        var before = services.ToArray();

        var error = Assert.Throws<InvalidOperationException>(() => services.AddDelayQ(q =>
        {
            q.AddProducer<Expiry>();
            q.AddHandlersFromAssemblyContaining<Notices>();
        }));
        Assert.Contains(nameof(Reminder), error.Message);
        Assert.Equal(before, services.ToArray());

        services.AddDelayQ(q =>
        {
            q.AddConsumer<Reminder, Notices>(o => o.QueueName = "second");
            q.AddProducer<Expiry>();
            q.AddHandlersFromAssemblyContaining<Notices>();
        });
        Assert.Single(services, d => d.ServiceType == typeof(IHostedService));
        using var provider = services.BuildServiceProvider(validateScopes: true);
        using var scope = provider.CreateScope();
        Assert.Same(scope.ServiceProvider.GetRequiredKeyedService<IDelayMessageHandler<Reminder>>("second"),
            scope.ServiceProvider.GetRequiredService<IDelayMessageHandler<Reminder>>());
    }

    [Fact]
    public void LaterInvalidOrConflictingQueueDoesNotPartiallyRegisterTheBatch()
    {
        var services = new ServiceCollection();
        services.AddDelayQueueProducer<string>(o => o.QueueName = "existing");
        var before = services.ToArray();
        Assert.Throws<InvalidOperationException>(() => services.AddDelayQ(q =>
        {
            q.UseRedis("127.0.0.1:1");
            q.AddQueue<Reminder, Notices>();
            q.AddQueue<Expiry, OtherExpiry>(o => o.QueueName = "existing");
        }));
        Assert.Equal(before, services.ToArray());
        Assert.ThrowsAny<ArgumentException>(() => services.AddDelayQ(q =>
        {
            q.AddQueue<Reminder, Notices>();
            q.AddQueue<Expiry, OtherExpiry>(o => o.MaxConcurrency = 0);
        }));
        Assert.Equal(before, services.ToArray());
    }

    [Fact]
    public void HandlerCannotResolveThroughItsOwnServiceAlias()
    {
        var services = new ServiceCollection();
        services.AddScoped<IDelayMessageHandler<Reminder>, Notices>();
        var before = services.ToArray();
        Assert.Throws<ArgumentException>(() => services.AddDelayQ(q =>
        {
            q.AddProducer<int>();
            q.AddQueue<Reminder, IDelayMessageHandler<Reminder>>();
        }));
        Assert.Equal(before, services.ToArray());
        Assert.Throws<ArgumentException>(() =>
            services.AddDelayQueueConsumer<Reminder, IDelayMessageHandler<Reminder>>(_ => { }));
        Assert.Equal(before, services.ToArray());
    }

    private sealed class SelfDependent(IDelayMessageHandler<Reminder> inner) : IDelayMessageHandler<Reminder>
    {
        public Task HandleAsync(DelayMessage<Reminder> message, CancellationToken ct) => inner.HandleAsync(message, ct);
    }

    private sealed class GreedyHandler : IDelayMessageHandler<Reminder>
    {
        public GreedyHandler() { }
        public GreedyHandler(IDelayMessageHandler<Reminder> inner) { }
        public Task HandleAsync(DelayMessage<Reminder> message, CancellationToken ct) => Task.CompletedTask;
    }

    private sealed class NamedDecorator([FromKeyedServices("inner")] IDelayMessageHandler<Reminder> inner)
        : IDelayMessageHandler<Reminder>
    {
        public Task HandleAsync(DelayMessage<Reminder> message, CancellationToken ct) => inner.HandleAsync(message, ct);
    }

    [Fact]
    public void HandlerMayDependOnADifferentNamedQueueButNotItsOwn()
    {
        var services = new ServiceCollection();
        Assert.Throws<ArgumentException>(() => services.AddDelayQ(q =>
        {
            q.ConfigureDefaults(o => o.QueueName = "inner");
            q.AddConsumer<Reminder, NamedDecorator>();
        }));
        Assert.Empty(services);

        services.AddDelayQ(q =>
        {
            q.AddQueue<Reminder, Notices>(o => o.QueueName = "inner");
            q.AddQueue<Reminder, NamedDecorator>(o => o.QueueName = "audit");
        });
        using var provider = services.BuildServiceProvider(validateScopes: true);
        using var scope = provider.CreateScope();
        Assert.NotNull(scope.ServiceProvider.GetRequiredKeyedService<IDelayMessageHandler<Reminder>>("audit"));
    }

    private sealed class FactoryOnly : IDelayMessageHandler<Reminder>
    {
        private FactoryOnly() { }
        public static FactoryOnly Create() => new();
        public Task HandleAsync(DelayMessage<Reminder> message, CancellationToken ct) => Task.CompletedTask;
    }

    [Fact]
    public void InvalidHandlerConstructorsFailEarlyButRegisteredFactoriesArePreserved()
    {
        var services = new ServiceCollection();
        Assert.Throws<ArgumentException>(() => services.AddDelayQ(q => q.AddQueue<Reminder, SelfDependent>()));
        Assert.Throws<ArgumentException>(() => services.AddDelayQ(q => q.AddQueue<Reminder, GreedyHandler>()));
        Assert.Throws<ArgumentException>(() => services.AddDelayQ(q => q.AddConsumer<Reminder, FactoryOnly>()));
        Assert.Throws<ArgumentException>(() => services.AddDelayQueue<Reminder, AbstractHandler>(_ => { }));
        Assert.Empty(services);

        services.AddScoped(_ => FactoryOnly.Create());
        services.AddScoped(sp => new SelfDependent(sp.GetRequiredService<FactoryOnly>()));
        services.AddDelayQ(q =>
        {
            q.AddQueue<Reminder, FactoryOnly>(o => o.QueueName = "factory");
            q.AddQueue<Reminder, SelfDependent>(o => o.QueueName = "decorator");
        });
        using var provider = services.BuildServiceProvider(validateScopes: true);
        using var scope = provider.CreateScope();
        Assert.NotNull(scope.ServiceProvider.GetRequiredKeyedService<IDelayMessageHandler<Reminder>>("factory"));
        Assert.NotNull(scope.ServiceProvider.GetRequiredKeyedService<IDelayMessageHandler<Reminder>>("decorator"));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void HiddenFactoryCycleIsStoppedBeforeReentryAndDoesNotPoisonTheScope(bool createNestedScope)
    {
        var services = new ServiceCollection();
        var calls = 0;
        services.AddScoped(sp =>
        {
            // Bound recursion even if the guard regresses.
            if (++calls > 1) return new SelfDependent(new Notices());
            using var nested = createNestedScope ? sp.CreateScope() : null;
            return new SelfDependent((nested?.ServiceProvider ?? sp).GetRequiredService<IDelayMessageHandler<Reminder>>());
        });
        services.AddDelayQ(q => q.AddQueue<Reminder, SelfDependent>());
        using var provider = services.BuildServiceProvider(validateScopes: true);
        using var scope = provider.CreateScope();
        var error = Assert.Throws<InvalidOperationException>(() =>
            scope.ServiceProvider.GetRequiredService<IDelayMessageHandler<Reminder>>());
        Assert.Contains(nameof(SelfDependent), error.Message);
        Assert.Equal(1, calls);
        Assert.NotNull(scope.ServiceProvider.GetRequiredService<IDelayMessageHandler<Reminder>>());
        Assert.Equal(2, calls);
    }

    [Fact]
    public void IndependentProvidersCanResolveTheSameHandlerTypeInsideAFactory()
    {
        var inner = new ServiceCollection();
        inner.AddScoped(_ => new SelfDependent(new Notices()));
        inner.AddDelayQ(q => q.AddConsumer<Reminder, SelfDependent>());
        using var innerProvider = inner.BuildServiceProvider(validateScopes: true);
        using var innerScope = innerProvider.CreateScope();

        var outer = new ServiceCollection();
        outer.AddScoped(_ => new SelfDependent(innerScope.ServiceProvider.GetRequiredService<IDelayMessageHandler<Reminder>>()));
        outer.AddDelayQ(q => q.AddConsumer<Reminder, SelfDependent>());
        using var outerProvider = outer.BuildServiceProvider(validateScopes: true);
        using var outerScope = outerProvider.CreateScope();
        Assert.NotNull(outerScope.ServiceProvider.GetRequiredService<IDelayMessageHandler<Reminder>>());
    }

    [Fact]
    public void RejectEmptyBatchesAndInvalidRedisSettings()
    {
        var services = new ServiceCollection();
        Assert.Throws<InvalidOperationException>(() => services.AddDelayQ(_ => { }));
        foreach (var value in new string?[] { null, " ", "ssl=true" })
            Assert.ThrowsAny<ArgumentException>(() => services.AddDelayQ(q => q.UseRedis(value)));
        Assert.Throws<InvalidOperationException>(() => services.AddDelayQ(q =>
        {
            q.UseRedis("127.0.0.1:1");
            q.UseRedis("127.0.0.1:2");
        }));
        Assert.Empty(services);
    }
}
