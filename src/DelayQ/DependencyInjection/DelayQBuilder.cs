using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;

namespace DelayQ;

/// <summary>Collects queue registrations for one AddDelayQ call. No Redis I/O occurs during registration.</summary>
public sealed class DelayQBuilder
{
    private delegate void RegisterQueue(IServiceCollection services,
        Func<IServiceProvider, IConnectionMultiplexer>? redis);

    private readonly List<(Type Message, RegisterQueue Register)> _explicit = [];
    private readonly Dictionary<(Type Message, Type Handler), RegisterQueue> _discovered = [];
    private readonly List<Action<DelayQueueOptions>> _defaults = [];
    private ConfigurationOptions? _connection;
    private int _maxConcurrency = Environment.ProcessorCount;
    private int _maxRetries = DelayQueueOptions.DefaultMaxRetries;
    private bool _frozen;

    internal DelayQBuilder() { }

    /// <summary>Default handler concurrency for each queue in this registration.</summary>
    public int MaxConcurrency
    {
        get => _maxConcurrency;
        set { EnsureMutable(); _maxConcurrency = value; }
    }

    /// <summary>Default number of additional attempts after the first failure.</summary>
    public int MaxRetries
    {
        get => _maxRetries;
        set { EnsureMutable(); _maxRetries = value; }
    }

    /// <summary>
    /// Share one container-owned connection across these queues. Omit to use the application's
    /// existing IConnectionMultiplexer. Other Redis clients in the application are unaffected.
    /// </summary>
    public void UseRedis(string? connectionString)
    {
        EnsureMutable();
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        if (_connection is not null)
            throw new InvalidOperationException("Call UseRedis only once per AddDelayQ registration.");
        var connection = ConfigurationOptions.Parse(connectionString);
        if (connection.EndPoints.Count == 0)
            throw new ArgumentException("A Redis endpoint is required.", nameof(connectionString));
        _connection = connection;
    }

    /// <summary>Runs for each queue after the shared properties and before its own overrides.</summary>
    public void ConfigureDefaults(Action<DelayQueueOptions> configure)
    {
        EnsureMutable();
        ArgumentNullException.ThrowIfNull(configure);
        _defaults.Add(configure);
    }

    /// <summary>Register a producer, worker and admin API together.</summary>
    public void AddQueue<TMessage, THandler>(Action<DelayQueueOptions>? configure = null)
        where THandler : class, IDelayMessageHandler<TMessage>
        => Add<TMessage>(Consumer<TMessage, THandler>(producer: true, configure));

    /// <summary>Register a producer and admin API without starting a worker.</summary>
    public void AddProducer<TMessage>(Action<DelayQueueOptions>? configure = null)
        => Add<TMessage>((services, redis) =>
            ServiceCollectionExtensions.Register<TMessage>(services, Configure(configure), redis, producer: true));

    /// <summary>Register a worker and admin API without exposing a producer.</summary>
    public void AddConsumer<TMessage, THandler>(Action<DelayQueueOptions>? configure = null)
        where THandler : class, IDelayMessageHandler<TMessage>
        => Add<TMessage>(Consumer<TMessage, THandler>(producer: false, configure));

    private void Add<TMessage>(RegisterQueue register)
    {
        EnsureMutable();
        _explicit.Add((typeof(TMessage), register));
    }

    private RegisterQueue Consumer<TMessage, THandler>(bool producer, Action<DelayQueueOptions>? configure)
        where THandler : class, IDelayMessageHandler<TMessage>
        => (services, redis) => ServiceCollectionExtensions.RegisterConsumer<TMessage, THandler>(
            services, Configure(configure), redis, producer);

    /// <summary>
    /// Scan the marker assembly for public concrete handlers. Register combined queues for their
    /// message types unless explicitly configured in this batch. Repeated scans are harmless.
    /// </summary>
    [RequiresUnreferencedCode("Assembly scanning requires preserved handler types. AddQueue avoids scanning.")]
    [RequiresDynamicCode("Assembly scanning closes generic registrations at runtime. AddQueue avoids scanning.")]
    public void AddHandlersFromAssemblyContaining<TMarker>()
    {
        EnsureMutable();
        var discover = typeof(DelayQBuilder).GetMethod(nameof(Discover), BindingFlags.NonPublic | BindingFlags.Instance)!;
        foreach (var handler in typeof(TMarker).Assembly.GetExportedTypes())
        {
            if (!handler.IsClass || handler.IsAbstract || handler.ContainsGenericParameters) continue;
            foreach (var contract in handler.GetInterfaces())
            {
                if (!contract.IsGenericType || contract.GetGenericTypeDefinition() != typeof(IDelayMessageHandler<>))
                    continue;

                var message = contract.GetGenericArguments()[0];
                discover.MakeGenericMethod(message, handler).CreateDelegate<Action>(this)();
            }
        }
    }

    private void Discover<TMessage, THandler>() where THandler : class, IDelayMessageHandler<TMessage>
        => _discovered.TryAdd((typeof(TMessage), typeof(THandler)), Consumer<TMessage, THandler>(producer: true, null));

    internal void ApplyTo(IServiceCollection services)
    {
        _frozen = true;
        if (_explicit.Count == 0 && _discovered.Count == 0)
            throw new InvalidOperationException("AddDelayQ requires a queue or at least one public handler.");

        var explicitMessages = _explicit.Select(q => q.Message).ToHashSet();
        var registrations = _explicit.Select(q => q.Register).ToList();
        foreach (var group in _discovered.GroupBy(item => item.Key.Message))
        {
            if (explicitMessages.Contains(group.Key)) continue;
            if (ServiceCollectionExtensions.HasQueue(services, group.Key))
                throw new InvalidOperationException(
                    $"A queue for {group.Key} was registered before this scan. Register it explicitly in the same AddDelayQ call or use distinct explicit queues.");
            if (group.Count() > 1)
            {
                var handlers = string.Join(", ", group.Select(item => item.Key.Handler.FullName).Order(StringComparer.Ordinal));
                throw new InvalidOperationException(
                    $"Multiple handlers for {group.Key} ({handlers}). Use AddQueue with a distinct queue name for each handler.");
            }
            registrations.Add(group.Single().Value);
        }

        // Reuse single-queue validation, including collisions with earlier registrations.
        // A bad final queue must not leave partially registered services in the application.
        IServiceCollection staged = new ServiceCollection();
        foreach (var descriptor in services) staged.Add(descriptor);
        var start = staged.Count;
        Func<IServiceProvider, IConnectionMultiplexer>? resolve = null;
        if (_connection is { } connection)
        {
            var key = new object();
            // A private key alone still exposes the connection to KeyedService.AnyKey queries.
            staged.AddKeyedSingleton(key, (_, _) => new OwnedRedisConnection(connection));
            resolve = sp => sp.GetRequiredKeyedService<OwnedRedisConnection>(key).Connection;
        }

        foreach (var register in registrations) register(staged, resolve);
        for (var i = start; i < staged.Count; i++) services.Add(staged[i]);
    }

    private void EnsureMutable()
    {
        if (_frozen)
            throw new InvalidOperationException("Configure the builder inside AddDelayQ. Queue callbacks can only change their own options.");
    }

    private Action<DelayQueueOptions> Configure(Action<DelayQueueOptions>? overrides) => options =>
    {
        options.MaxConcurrency = MaxConcurrency;
        options.MaxRetries = MaxRetries;
        foreach (var apply in _defaults)
        {
            var previous = options.JsonOptions;
            apply(options);
            // A default may supply application-owned or read-only settings. Isolate subsequent
            // callbacks, but allow overrides to correct invalid defaults before the final snapshot.
            if (options.JsonOptions is { } json && (json.IsReadOnly || !ReferenceEquals(previous, json)))
                options.JsonOptions = new JsonSerializerOptions(json);
        }
        overrides?.Invoke(options);
    };

    internal sealed class OwnedRedisConnection(ConfigurationOptions configuration) : IDisposable, IAsyncDisposable
    {
        public IConnectionMultiplexer Connection { get; } = ConnectionMultiplexer.Connect(configuration);
        public void Dispose() => Connection.Dispose();
        public ValueTask DisposeAsync() => Connection.DisposeAsync();
    }
}
