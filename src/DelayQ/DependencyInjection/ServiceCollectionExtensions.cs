using DelayQ.Internal;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using StackExchange.Redis;

namespace DelayQ;

/// <summary>
/// Extension methods for registering DelayQ services with the DI container.
/// </summary>
public static class ServiceCollectionExtensions
{
    /// <summary>
    /// Registers a delay queue producer and background consumer for the given message type.
    /// </summary>
    /// <typeparam name="TMessage">The message payload type.</typeparam>
    /// <typeparam name="THandler">The handler implementation type.</typeparam>
    /// <param name="services">The service collection.</param>
    /// <param name="redis">An existing <see cref="IConnectionMultiplexer"/> instance.</param>
    /// <param name="configure">Action to configure <see cref="DelayQueueOptions"/>.</param>
    /// <returns>The service collection for chaining.</returns>
    public static IServiceCollection AddDelayQueue<TMessage, THandler>(
        this IServiceCollection services,
        IConnectionMultiplexer redis,
        Action<DelayQueueOptions> configure)
        where THandler : class, IDelayMessageHandler<TMessage>
    {
        var options = new DelayQueueOptions { QueueName = typeof(TMessage).Name };
        configure(options);

        // Register options as singleton so producer and service share the same instance
        services.TryAddSingleton(redis);

        // Producer: IDelayQueue<TMessage>
        services.AddSingleton<IDelayQueue<TMessage>>(sp =>
            new DelayQueueProducer<TMessage>(
                sp.GetRequiredService<IConnectionMultiplexer>(),
                options));

        // Handler: scoped by default to allow scoped dependencies (e.g. DbContext)
        services.AddScoped<THandler>();
        services.AddScoped<IDelayMessageHandler<TMessage>>(sp => sp.GetRequiredService<THandler>());

        // Hosted service: orchestrates ScanWorker + ConsumerWorker
        services.AddHostedService(sp =>
            new DelayQueueService<TMessage>(
                sp.GetRequiredService<IConnectionMultiplexer>(),
                options,
                // Create a scope for each hosted service invocation so scoped handlers work
                new ScopedHandlerWrapper<TMessage>(sp),
                sp.GetRequiredService<Microsoft.Extensions.Logging.ILogger<DelayQueueService<TMessage>>>()));

        return services;
    }

    /// <summary>
    /// Overload that resolves <see cref="IConnectionMultiplexer"/> from DI.
    /// Requires <c>services.AddSingleton&lt;IConnectionMultiplexer&gt;(...)</c> to be called beforehand.
    /// </summary>
    public static IServiceCollection AddDelayQueue<TMessage, THandler>(
        this IServiceCollection services,
        Action<DelayQueueOptions> configure)
        where THandler : class, IDelayMessageHandler<TMessage>
    {
        var options = new DelayQueueOptions { QueueName = typeof(TMessage).Name };
        configure(options);

        services.AddSingleton<IDelayQueue<TMessage>>(sp =>
            new DelayQueueProducer<TMessage>(
                sp.GetRequiredService<IConnectionMultiplexer>(),
                options));

        services.AddScoped<THandler>();
        services.AddScoped<IDelayMessageHandler<TMessage>>(sp => sp.GetRequiredService<THandler>());

        services.AddHostedService(sp =>
            new DelayQueueService<TMessage>(
                sp.GetRequiredService<IConnectionMultiplexer>(),
                options,
                new ScopedHandlerWrapper<TMessage>(sp),
                sp.GetRequiredService<Microsoft.Extensions.Logging.ILogger<DelayQueueService<TMessage>>>()));

        return services;
    }
}
