using System.Diagnostics;
using System.Runtime.CompilerServices;
using DelayQ.Internal;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using Xunit;

namespace DelayQ.Tests;

internal sealed class RedisFactAttribute : FactAttribute
{
    public RedisFactAttribute(string? mode = null)
    {
        if (mode is not null && mode != Environment.GetEnvironmentVariable("DELAYQ_TEST_MODE"))
            Skip = $"Run tests/run-redis.ps1 -{mode} to provision the dedicated test server.";
        else if (Environment.GetEnvironmentVariable("DELAYQ_TEST_REDIS_PORT") is null)
            Skip = "Run tests/run-redis.ps1 to provision a disposable Redis container.";
    }
}

public abstract class RedisTest : IAsyncLifetime
{
    private readonly List<IHost> _hosts = [];
    private readonly HashSet<RedisKey> _keys = [];
    protected static readonly TimeSpan Timeout = TimeSpan.FromSeconds(8);
    protected string Name { get; } = $"test-{Guid.NewGuid():N}";
    protected IConnectionMultiplexer Redis { get; private set; } = null!;
    protected IDatabase Db => Redis.GetDatabase();
    private protected RedisKeyHelper Keys { get; private set; } = null!;
    protected const string Group = "tests";

    public async Task InitializeAsync()
    {
        if (!ushort.TryParse(Environment.GetEnvironmentVariable("DELAYQ_TEST_REDIS_PORT"), out var port) || port == 0)
            throw new InvalidOperationException("A disposable local Redis port is required.");
        // Each case gets a separate multiplexer. Allow a bounded initial handshake retry when
        // all target frameworks connect through Docker's forwarded port at the same time.
        Redis = await ConnectionMultiplexer.ConnectAsync(new ConfigurationOptions
        {
            EndPoints = { { "127.0.0.1", port } },
            ConnectTimeout = 2500,
            ConnectRetry = 3,
            AbortOnConnectFail = true
        });
        Keys = TrackKeys(new DelayQueueOptions { QueueName = Name });
    }

    public async Task DisposeAsync()
    {
        try
        {
            foreach (var host in Enumerable.Reverse(_hosts).ToArray())
                await StopAndDisposeAsync(host);
            await Task.WhenAll(_keys.Select(key => Db.KeyDeleteAsync(key)));
        }
        finally
        {
            Redis?.Dispose();
        }
    }

    protected async Task StopAndDisposeAsync(IHost host)
    {
        _hosts.Remove(host);
        using var cts = new CancellationTokenSource(Timeout);
        try { await host.StopAsync(cts.Token); }
        finally { host.Dispose(); }
    }

    private protected RedisKeyHelper TrackKeys(DelayQueueOptions options)
    {
        var keys = new RedisKeyHelper(options);
        _keys.UnionWith([keys.DelayZSet, keys.PayloadsHash, keys.InFlightHash, keys.ReadyStream, keys.DeadLetterStream]);
        return keys;
    }

    protected void Configure(DelayQueueOptions options)
    {
        options.QueueName = Name;
        options.ConsumerGroup = Group;
        options.MaxConcurrency = 2;
        options.PollingInterval = TimeSpan.FromMilliseconds(20);
        options.RetryBaseDelay = TimeSpan.FromMilliseconds(30);
        options.PelClaimInterval = TimeSpan.FromMilliseconds(40);
        options.PelClaimAfter = TimeSpan.FromMilliseconds(600);
    }

    protected IHost HostWith(Action<IServiceCollection> register)
    {
        var builder = new HostBuilder().ConfigureServices(services =>
        {
            services.AddSingleton(Redis);
            register(services);
            services.AddLogging(l => l.ClearProviders());
        });
        var host = builder.Build();
        _hosts.Add(host);
        return host;
    }

    protected IHost Consumer(Func<DelayMessage<string>, CancellationToken, Task> onMessage,
        Action<DelayQueueOptions>? configure = null)
        => HostWith(services =>
        {
            services.AddSingleton(onMessage);
            services.AddDelayQueue<string, Handler>(options =>
            {
                Configure(options);
                configure?.Invoke(options);
            });
        });

    protected IHost Producer() => HostWith(s => s.AddDelayQueueProducer<string>(Configure));
    protected static IDelayQueue<string> Queue(IHost host)
        => host.Services.GetRequiredService<IDelayQueue<string>>();
    protected static IDelayQueueAdmin<string> Admin(IHost host)
        => host.Services.GetRequiredService<IDelayQueueAdmin<string>>();

    private protected ScanWorker Scanner(int batch = 200)
    {
        var options = new DelayQueueOptions { QueueName = Name, ScanBatchSize = batch, StreamMaxLength = 1 };
        Configure(options);
        return new ScanWorker(Db, options, Keys, NullLogger.Instance);
    }

    protected static TaskCompletionSource Signal()
        => new(TaskCreationOptions.RunContinuationsAsynchronously);

    protected static async Task UntilAsync(Func<Task<bool>> condition,
        [CallerArgumentExpression(nameof(condition))] string? expected = null)
    {
        var timer = Stopwatch.StartNew();
        while (timer.Elapsed < Timeout)
        {
            if (await condition()) return;
            await Task.Delay(15);
        }
        Assert.Fail($"Timed out waiting for {expected}");
    }

    protected sealed class Handler(Func<DelayMessage<string>, CancellationToken, Task> onMessage)
        : IDelayMessageHandler<string>
    {
        public Task HandleAsync(DelayMessage<string> message, CancellationToken ct) => onMessage(message, ct);
    }
}
