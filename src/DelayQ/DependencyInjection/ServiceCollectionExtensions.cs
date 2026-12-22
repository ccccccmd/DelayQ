using System.Reflection;
using DelayQ.Internal;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;

namespace DelayQ;

/// <summary>Register queues by name. Single-queue applications may use unkeyed injection.</summary>
public static class ServiceCollectionExtensions
{
    /// <summary>Register multiple queues with shared defaults and one optional Redis connection.</summary>
    public static IServiceCollection AddDelayQ(this IServiceCollection services, Action<DelayQBuilder> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);
        var builder = new DelayQBuilder();
        configure(builder);
        builder.ApplyTo(services);
        return services;
    }

    public static IServiceCollection AddDelayQueue<TMessage, THandler>(
        this IServiceCollection services, IConnectionMultiplexer redis, Action<DelayQueueOptions> configure)
        where THandler : class, IDelayMessageHandler<TMessage>
    {
        ArgumentNullException.ThrowIfNull(redis);
        RegisterConsumer<TMessage, THandler>(services, configure, _ => redis, producer: true);
        services.TryAddSingleton(redis);
        return services;
    }

    public static IServiceCollection AddDelayQueue<TMessage, THandler>(
        this IServiceCollection services, Action<DelayQueueOptions> configure)
        where THandler : class, IDelayMessageHandler<TMessage>
        => RegisterConsumer<TMessage, THandler>(services, configure, null, producer: true);

    /// <summary>Registers a standalone producer and admin API. No workers are started.</summary>
    public static IServiceCollection AddDelayQueueProducer<TMessage>(
        this IServiceCollection services, Action<DelayQueueOptions> configure)
    {
        Register<TMessage>(services, configure, null, producer: true);
        return services;
    }

    /// <summary>Registers the scheduler, consumers and admin API without the producer interface.</summary>
    public static IServiceCollection AddDelayQueueConsumer<TMessage, THandler>(
        this IServiceCollection services, Action<DelayQueueOptions> configure)
        where THandler : class, IDelayMessageHandler<TMessage>
        => RegisterConsumer<TMessage, THandler>(services, configure, null, producer: false);

    internal static IServiceCollection RegisterConsumer<T, THandler>(IServiceCollection services,
        Action<DelayQueueOptions> configure, Func<IServiceProvider, IConnectionMultiplexer>? redis, bool producer)
        where THandler : class, IDelayMessageHandler<T>
    {
        var options = Register<T>(services, configure, redis, producer, typeof(THandler));
        services.TryAddScoped<THandler>();
        services.AddKeyedScoped<IDelayMessageHandler<T>>(options.QueueName, HandlerReference<T, THandler>.Resolve);
        if (IsFirst<T>(services, r => r.Consumer))
        {
            // Preserve registration order. The selected handler replaces earlier registrations,
            // and applications may still register an unkeyed decorator after AddDelayQueue.
            services.AddScoped<IDelayMessageHandler<T>>(sp =>
                sp.GetRequiredKeyedService<IDelayMessageHandler<T>>(sp.GetRequiredService<QueueNames<T>>().Consumer));
        }

        // AddHostedService deduplicates implementations by type. Each queue needs its own worker.
        services.AddSingleton<IHostedService>(sp => new DelayQueueService<T>(
            ResolveRedis(sp, redis), options,
            new ScopedHandlerWrapper<T>(sp, sp.GetRequiredService<QueueNames<T>>().SingleConsumer ? null : options.QueueName),
            sp.GetRequiredService<ILogger<DelayQueueService<T>>>(),
            sp.GetService<IHostApplicationLifetime>()));
        return services;
    }

    private static void ValidateHandler<T>(IServiceCollection services, Type handler, string queueName)
    {
        var contract = typeof(IDelayMessageHandler<T>);
        if (handler == contract)
            throw new ArgumentException($"Specify the handler implementation instead of its own service alias {contract}.");

        // TryAddScoped keeps an application's instance or factory, including private constructors.
        var existing = services.LastOrDefault(d => !d.IsKeyedService && d.ServiceType == handler);
        if (existing is not null && existing.ImplementationType is null) return;
        var implementation = existing?.ImplementationType ?? handler;
        var constructors = implementation.GetConstructors();
        if (implementation.IsAbstract || constructors.Length == 0)
            throw new ArgumentException($"Handler {implementation} needs a public constructor or a registered factory.");
        // The alias is always resolvable, so DI prefers a single alias parameter to an empty constructor.
        // A decorator may explicitly request the handler of another queue.
        bool IsOwnAlias(ParameterInfo p) => p.ParameterType == contract &&
            (p.GetCustomAttribute<FromKeyedServicesAttribute>()?.Key is not { } key || key.Equals(queueName));
        if (constructors.All(c => c.GetParameters().Any(IsOwnAlias)) ||
            constructors.Any(c => c.GetParameters() is [var only] && IsOwnAlias(only)))
            throw new ArgumentException($"Handler {implementation} depends on its own service {contract}. " +
                "Inject a concrete handler or register a separate decorator.");
    }

    internal static bool HasQueue(IServiceCollection services, Type message) =>
        services.Any(d => d.ServiceType == typeof(Registration) &&
            d.ImplementationInstance is Registration r && r.Type == message);

    private static IConnectionMultiplexer ResolveRedis(IServiceProvider sp, Func<IServiceProvider, IConnectionMultiplexer>? redis)
        => redis is null ? sp.GetRequiredService<IConnectionMultiplexer>() : redis(sp);

    internal static DelayQueueOptions Register<T>(IServiceCollection services, Action<DelayQueueOptions> configure,
        Func<IServiceProvider, IConnectionMultiplexer>? redis, bool producer, Type? handler = null)
    {
        ArgumentNullException.ThrowIfNull(configure);
        var settings = new DelayQueueOptions { QueueName = typeof(T).Name };
        configure(settings);
        var options = settings.Snapshot();
        var name = options.QueueName;
        if (handler is not null) ValidateHandler<T>(services, handler, name);
        var key = new RedisKeyHelper(options).ReadyStream;
        if (services.Any(d => d.ServiceType == typeof(Registration) && d.ImplementationInstance is Registration r
            && (r.Key == key || (r.Type == typeof(T) && r.Name == name))))
            throw new InvalidOperationException($"Duplicate DelayQ registration for '{name}' ({typeof(T)}). " +
                "Use distinct queue names or register both roles together with AddQueue or AddDelayQueue.");

        services.AddSingleton(new Registration(typeof(T), name, key, producer, handler is not null));
        services.TryAddSingleton(sp => new QueueNames<T>(sp.GetServices<Registration>()));
        services.AddKeyedSingleton<DelayQueueProducer<T>>(name, (sp, _) =>
            new DelayQueueProducer<T>(ResolveRedis(sp, redis), options));
        services.AddKeyedSingleton<IDelayQueueAdmin<T>>(name, (sp, _) =>
            sp.GetRequiredKeyedService<DelayQueueProducer<T>>(name));
        if (IsFirst<T>(services, _ => true))
            services.AddSingleton<IDelayQueueAdmin<T>>(sp =>
                sp.GetRequiredKeyedService<IDelayQueueAdmin<T>>(sp.GetRequiredService<QueueNames<T>>().Admin));
        if (producer)
        {
            services.AddKeyedSingleton<IDelayQueue<T>>(name, (sp, _) =>
                sp.GetRequiredKeyedService<DelayQueueProducer<T>>(name));
            if (IsFirst<T>(services, r => r.Producer))
                services.AddSingleton<IDelayQueue<T>>(sp =>
                    sp.GetRequiredKeyedService<IDelayQueue<T>>(sp.GetRequiredService<QueueNames<T>>().Producer));
        }
        return options;
    }

    private static bool IsFirst<T>(IServiceCollection services, Func<Registration, bool> matches) =>
        services.Count(d => d.ServiceType == typeof(Registration) &&
            d.ImplementationInstance is Registration r && r.Type == typeof(T) && matches(r)) == 1;

    // Cache selection per service provider. Resolving a scoped handler must not enumerate
    // registrations for every message or retain a reference to the mutable service collection.
    private sealed class QueueNames<T>
    {
        private readonly string? _consumer;
        private readonly string? _producer;
        private readonly string? _admin;

        public QueueNames(IEnumerable<Registration> registrations)
        {
            var queues = registrations.Where(r => r.Type == typeof(T)).ToArray();
            _admin = Single(queues);
            _consumer = Single(queues.Where(r => r.Consumer));
            _producer = Single(queues.Where(r => r.Producer));
        }

        public bool SingleConsumer => _consumer is not null;
        public string Consumer => _consumer ?? throw Ambiguous();
        public string Producer => _producer ?? throw Ambiguous();
        public string Admin => _admin ?? throw Ambiguous();

        private static string? Single(IEnumerable<Registration> queues) =>
            queues.Take(2).ToArray() is [var only] ? only.Name : null;

        private static InvalidOperationException Ambiguous() =>
            new($"Multiple DelayQ queues for {typeof(T).Name}. Resolve by queue name with GetRequiredKeyedService.");
    }

    private sealed record Registration(Type Type, string Name, RedisKey Key, bool Producer, bool Consumer);

    // DI factories can hide synchronous cycles across scopes. Reuse a small stack per thread
    // and compare root singletons only when a factory actually nests another resolution.
    [ThreadStatic] private static Stack<(Type Handler, IServiceProvider Scope)>? _resolving;

    // Only the registration of THandler owns disposal, including when it comes from a custom factory.
    private sealed class HandlerReference<T, THandler>(THandler handler) : IDelayMessageHandler<T>
        where THandler : class, IDelayMessageHandler<T>
    {
        public static IDelayMessageHandler<T> Resolve(IServiceProvider sp, object? key)
        {
            var stack = _resolving ??= new();
            var type = typeof(HandlerReference<T, THandler>);
            foreach (var (active, scope) in stack)
            {
                if (active == type && ReferenceEquals(scope.GetRequiredService<QueueNames<T>>(), sp.GetRequiredService<QueueNames<T>>()))
                    throw new InvalidOperationException($"Circular handler dependency for {typeof(THandler)} on queue '{key}'.");
            }
            stack.Push((type, sp));
            try { return new HandlerReference<T, THandler>(sp.GetRequiredService<THandler>()); }
            finally { stack.Pop(); }
        }

        public Task HandleAsync(DelayMessage<T> message, CancellationToken ct) => handler.HandleAsync(message, ct);
    }
}
