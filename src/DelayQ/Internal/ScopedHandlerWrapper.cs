using Microsoft.Extensions.DependencyInjection;

namespace DelayQ.Internal;

/// <summary>Resolve only this queue's handler in a fresh scope per delivery.</summary>
internal sealed class ScopedHandlerWrapper<T>(IServiceProvider root, string? queueName) : IDelayMessageHandler<T>
{
    public async Task HandleAsync(DelayMessage<T> message, CancellationToken ct)
    {
        await using var scope = root.CreateAsyncScope();
        // A single consumer may have an existing unkeyed decorator for auditing or idempotency.
        var handler = queueName is null
            ? scope.ServiceProvider.GetRequiredService<IDelayMessageHandler<T>>()
            : scope.ServiceProvider.GetRequiredKeyedService<IDelayMessageHandler<T>>(queueName);
        await handler.HandleAsync(message, ct);
    }
}
