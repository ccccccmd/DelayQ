# DelayQ

Schedule .NET messages in Redis with cancellation, retries, dead letters and recovery of unacknowledged work. DelayQ supports .NET 8, 9, 10 and 11 and uses Redis Streams, sorted sets and Lua.

## Register queues

Set `ConnectionStrings__Redis` to your Redis endpoint. Omit `UseRedis` to reuse an unkeyed `IConnectionMultiplexer` singleton registered by your application.

```csharp
using DelayQ;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddDelayQ(q =>
{
    q.UseRedis(builder.Configuration.GetConnectionString("Redis"));
    q.MaxConcurrency = 4;
    q.AddQueue<OrderTimeout, OrderHandler>(o =>
    {
        o.QueueName = "order-timeout-quickstart";
        o.ConsumerGroup = "orders";
    });
});
await builder.Build().RunAsync();

public record OrderTimeout(string OrderId);

public sealed class OrderHandler(ILogger<OrderHandler> logger) : IDelayMessageHandler<OrderTimeout>
{
    public Task HandleAsync(DelayMessage<OrderTimeout> message, CancellationToken ct)
    {
        logger.LogInformation("Checking order {Id}", message.Payload.OrderId);
        return Task.CompletedTask;
    }
}
```

Add another `q.AddQueue<TMessage, THandler>()` for each message type or call `q.AddHandlersFromAssemblyContaining<Program>()` to discover public handlers. Explicit registrations take precedence within that call. Scanning a message type already registered in a previous call fails. For multiple queues of the same type, specify distinct names explicitly.

Each queue has its own concurrency limit. `UseRedis` shares one private connection per `AddDelayQ` call and root service provider. The container creates it on first use and disposes it on shutdown.

Inject `IDelayQueue<OrderTimeout>` to schedule or cancel a message.

```csharp
await queue.EnqueueAsync(new OrderTimeout("A42"), TimeSpan.FromMinutes(30), "timeout-A42");
bool cancelled = await queue.CancelAsync("timeout-A42");
```

Use one consumer group per queue and make handlers idempotent. Only scheduled messages can be replaced or cancelled. For Redis Cluster, enable `UseClusterHashTag` consistently on every application before writing to a new queue.

Stop previous workers before upgrading. Keep the existing group and grant access to the new `inflight` hash. Drain legacy unread and pending messages before replaying dead letters. Script caching uses `EVAL`, `SCRIPT LOAD` and `EVALSHA`. Set `UseScriptCache = false` for accounts restricted to `EVAL` for scripting.

See the [project guide](https://github.com/ccccccmd/DelayQ#readme) for deployment, compatibility and recovery details.
