using Microsoft.Extensions.DependencyInjection;

namespace DelayQ.Internal;

/// <summary>
/// Wraps a scoped <see cref="IDelayMessageHandler{T}"/> so that each message
/// is processed in its own DI scope. This allows handlers to depend on scoped
/// services such as EF Core DbContext.
/// </summary>
internal sealed class ScopedHandlerWrapper<T> : IDelayMessageHandler<T>
{
    private readonly IServiceProvider _rootProvider;

    public ScopedHandlerWrapper(IServiceProvider rootProvider)
        => _rootProvider = rootProvider;

    public async Task HandleAsync(DelayMessage<T> message, CancellationToken ct)
    {
        await using var scope = _rootProvider.CreateAsyncScope();
        var handler = scope.ServiceProvider.GetRequiredService<IDelayMessageHandler<T>>();
        await handler.HandleAsync(message, ct);
    }
}
