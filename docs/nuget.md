# DelayQ

[Interactive demo](https://ccccccmd.github.io/DelayQ/) · [Source and examples](https://github.com/ccccccmd/DelayQ) · [中文指南](https://github.com/ccccccmd/DelayQ/blob/main/docs/guide.zh-CN.md)

DelayQ schedules messages in Redis for .NET 8, 9, 10 and 11. Workers reclaim abandoned deliveries, retry failures and send messages to a dead-letter queue when retries run out. Use Redis 5.0 or later with Streams, sorted sets and Lua.

## Register queues

Set `ConnectionStrings__Redis` to your Redis endpoint. To reuse your app's unkeyed `IConnectionMultiplexer` singleton, omit `UseRedis`.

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

Call `AddQueue` per queue or scan public handlers with `q.AddHandlersFromAssemblyContaining<Program>()`. The scan skips explicit registrations in the same `AddDelayQ` call. A conflict with an earlier call fails registration. For multiple queues of one type, name and register each explicitly.

Concurrency limits apply per queue. With `UseRedis`, each root container opens one private connection per `AddDelayQ` call on first use and disposes it on shutdown.

## Schedule and cancel an order check

Inject `IDelayQueue<OrderTimeout>` as `queue`. Cancel the check when the customer pays.

```csharp
await queue.EnqueueAsync(new OrderTimeout("A42"), TimeSpan.FromMinutes(30), "timeout-A42");
bool cancelled = await queue.CancelAsync("timeout-A42");
```

Reusing `timeout-A42` replaces a scheduled check. Once it reaches the stream, cancellation cannot stop it. Delivery is at least once. Make the handler idempotent by closing only orders still awaiting payment.

## Redis setup and upgrades

- All replicas of a queue must share one consumer group.
- For Redis Cluster, enable `UseClusterHashTag` everywhere before the first write. It changes the queue's keys.
- Script caching requires `EVAL`, `SCRIPT LOAD` and `EVALSHA`. For EVAL-only accounts, set `UseScriptCache = false`.

When [upgrading](https://github.com/ccccccmd/DelayQ#upgrade-an-existing-queue), stop old workers first. Keep the group and grant access to the new `inflight` hash. Drain old unread and pending messages before replaying dead letters.
