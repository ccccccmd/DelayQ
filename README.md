# DelayQ

<img src="delayq-logo.png" alt="DelayQ logo" width="80" align="right" />

DelayQ is a Redis-backed delay queue for .NET 8, 9, 10 and 11. Schedule order timeouts and reminders, then process them in your app or in a separate worker.

[Quick start](#quick-start) · [Worker sample](samples/WorkerServiceSample) · [Upgrade guide](#upgrade-an-existing-queue) · [Benchmarks](docs/benchmarks.md) · [Changelog](CHANGELOG.md) · [中文指南](docs/guide.zh-CN.md)

## Architecture

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="diagram/architecture.svg">
  <img src="diagram/architecture.light.svg" width="100%" alt="A producer schedules messages in Redis. A worker moves due messages to the ready stream, reads new entries or reclaims idle ones, and runs the handler. Successful deliveries are acknowledged. Failures are rescheduled or sent to dead letters for manual replay.">
</picture>

The worker runs the scheduler and the consumer. A Lua script moves due messages into the ready stream. The consumer renews active leases and reclaims abandoned work. Delivery is **at least once**, so make handlers idempotent. See [delivery and recovery](#delivery-and-recovery) for failure and cancellation behavior.

## Quick start

Use Redis 5.0 or later with Streams and Lua. Give each environment an isolated database or a unique key prefix.

```sh
dotnet add package DelayQ
```

For unreleased changes, reference [the project](src/DelayQ/DelayQ.csproj) directly. In a .NET Worker Service, set `ConnectionStrings__Redis` to your Redis endpoint. The [sample](samples/WorkerServiceSample) uses `localhost:6379` in Development.

```csharp
using DelayQ;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddDelayQ(q =>
{
    q.UseRedis(builder.Configuration.GetConnectionString("Redis"));
    q.MaxConcurrency = 4;
    q.MaxRetries = 3;
    q.ConfigureDefaults(o => o.ConsumerGroup = "orders");
    q.AddQueue<OrderTimeout, OrderHandler>(o => o.QueueName = "order-timeout-quickstart");
});

await builder.Build().RunAsync();

public record OrderTimeout(string OrderId);

public sealed class OrderHandler(ILogger<OrderHandler> logger) : IDelayMessageHandler<OrderTimeout>
{
    public Task HandleAsync(DelayMessage<OrderTimeout> message, CancellationToken ct)
    {
        logger.LogInformation("Checking order {Id} on attempt {Attempt}",
            message.Payload.OrderId, message.RetryCount + 1);
        // Recheck payment state and apply the business update idempotently.
        return Task.CompletedTask;
    }
}
```

Inject `IDelayQueue<OrderTimeout>` into a service. A producer can enqueue as soon as the connection is available, including before hosted services start.

```csharp
string id = await queue.EnqueueAsync(new OrderTimeout("A42"), TimeSpan.FromMinutes(30), "timeout-A42");
bool cancelled = await queue.CancelAsync(id);
await queue.EnqueueBatchAsync([
    (new OrderTimeout("B12"), TimeSpan.FromMinutes(10)),
    (new OrderTimeout("C07"), TimeSpan.FromMinutes(20))
]);
```

## Multiple queues

Call `AddQueue<TMessage, THandler>()` for each queue, or scan an assembly for public, concrete handlers. This example keeps the existing order queue and discovers the other handlers in the same assembly.

```csharp
builder.Services.AddDelayQ(q =>
{
    q.UseRedis(builder.Configuration.GetConnectionString("Redis"));
    q.MaxConcurrency = 2;
    q.ConfigureDefaults(o => o.ConsumerGroup = "orders");
    q.AddQueue<OrderTimeout, OrderHandler>(o =>
    {
        o.QueueName = "order-timeout-quickstart";
        o.MaxConcurrency = 4;
    });
    q.AddHandlersFromAssemblyContaining<Program>();
});
```

- `UseRedis` creates one private connection on first use per `AddDelayQ` call and root service provider. The container disposes it. Omit `UseRedis` to reuse the application's unkeyed `IConnectionMultiplexer` singleton. A failed initial connection can prevent workers from starting.
- Shared properties apply first, followed by `ConfigureDefaults` callbacks in declaration order and then the queue's overrides. Change the options passed to each callback. The builder is frozen by then. Ten queues at four slots each can run 40 handlers in one process.
- Scanning uses the message type's simple name. Preserve existing Redis names when migrating. Explicit registrations take precedence within the same call, regardless of order. A scan that would add a queue for a previously registered type fails. Register multiple queues for one type explicitly with distinct names.
- The [Worker sample](samples/WorkerServiceSample/Program.cs) checks [defaults and overrides](samples/WorkerServiceSample/appsettings.json) at startup. Unknown options and unmatched message names stop startup. New public handlers can use the defaults without editing `Program.cs`.

Register a concrete handler with a public constructor or supply a factory for it. A handler must not depend on its own `IDelayMessageHandler<T>` alias. Explicit registration avoids assembly scanning. Full trimming and Native AOT compatibility have not been verified.

## Choose a deployment

`AddQueue` and scanning register both roles. To split roles, use `q.AddProducer<TMessage>()` in the API and `q.AddConsumer<TMessage, THandler>()` in the worker. Keep the same queue name, prefix, group and JSON configuration in both processes.

The original `AddDelayQueue`, `AddDelayQueueProducer` and `AddDelayQueueConsumer` methods remain available. The following processes each supply their own `IConnectionMultiplexer` through dependency injection.

```csharp
// API process
services.AddDelayQueueProducer<OrderTimeout>(o =>
{
    o.QueueName = "order-timeout-quickstart";
    o.ConsumerGroup = "orders";
});

// Worker process
services.AddDelayQueueConsumer<OrderTimeout, OrderHandler>(o =>
{
    o.QueueName = "order-timeout-quickstart";
    o.ConsumerGroup = "orders";
});
```

For multiple queues carrying the same message type, use distinct names and resolve by name. Unkeyed resolution is available when there is a single matching queue.

```csharp
var producer = provider.GetRequiredKeyedService<IDelayQueue<OrderTimeout>>("order-timeout-quickstart");
var admin = provider.GetRequiredKeyedService<IDelayQueueAdmin<OrderTimeout>>("order-timeout-quickstart");
var stats = await admin.GetStatisticsAsync();
var page = await admin.GetDeadLettersAsync(count: 25);
```

## Delivery and recovery

- **At least once.** A worker may crash after applying a business change and before confirming it. Make the handler idempotent. Redis durability, failover and eviction settings affect delivery. Retain enough memory for the backlog and dead letters.
- **One group per physical queue.** Multiple worker replicas may use the same group. A conflicting group stops processing to protect its entries. Use separate queues for fan-out.
- **Message identity.** A supplied `MessageId` updates an existing schedule. Cancellation only applies while scheduled. A new enqueue gets a fresh `DeliveryId` that survives retries. A prior in-flight attempt may still run. It cannot overwrite or delete the newer schedule. A superseded failure is recorded in the DLQ.
- **Recovery.** Workers renew active entries and reclaim idle ones. A reader hands each batch to the worker after verifying ownership. Pending and new work share the available slots. Losing a lease cancels the affected handler. Shutdown leaves interrupted work pending. A retry preserves the original payload and writes its schedule before acknowledging the original. Redis script errors do not roll back earlier commands, so use dedicated keys with consistent types and permissions.
- **Batching.** Each call sends bounded chunks. An exception or cancellation may leave earlier chunks committed. Batch items get generated IDs. For safe resubmission, use explicit business IDs with individual enqueues and idempotent handlers.
- **Operations.** `GetReadyCountAsync` counts unread entries. Pending work is reported separately. Redis errors propagate. The [group lag](https://redis.io/docs/latest/commands/xinfo-groups/) fallback scans a fixed range in pages, which can be expensive on large old queues. Inspect dead letters using the exclusive `afterId` cursor. `ReplayAsync(entryId)` starts a new delivery unless there is an active message with that ID. `DeleteDeadLetterAsync(entryId)` permanently removes the selected record. Limit access to these APIs and their raw payloads.

## Settings

| Option | Default | Behavior |
| --- | --- | --- |
| `QueueName`, `KeyPrefix` | Message type name, `rdq` | Use a unique physical queue for each payload contract |
| `ConsumerGroup`, `ConsumerName` | `default-group`, machine name | Worker names receive a unique suffix |
| `PollingInterval`, `ConsumePollingInterval` | 1 s, inherits scan interval | An earlier deadline shortens the scan wait. A local move wakes the reader. Polling covers other workers |
| `ScanBatchSize`, `EnqueueBatchSize` | 200 each | At most 1,000 items per script |
| `MaxBatchPayloadBytes` | 1 MiB | Soft limit per enqueue, scan or handoff script. Larger messages are handled individually |
| `ConsumeBatchSize`, `MaxConcurrency` | 10, processor count | The initial read uses free handler slots. Ownership transfers use batches of at most 64 entries |
| `PelClaimAfter`, `PelClaimInterval` | 60 s, 30 s | Renew every third of the idle threshold. Allow for Redis and process pauses |
| `MaxRetries`, `RetryBaseDelay`, `RetryMaxDelay` | 3, 5 s, 1 day | Exponential backoff. Zero retries routes the first failure to dead letters |
| `UseRetryJitter`, `RetryDelayProvider` | false, null | Optional 50–100% jitter. A custom policy receives the one-based retry number and exception. Return null to stop |
| `UseClusterHashTag` | false | Enable before using a new Redis Cluster queue |
| `UseScriptCache` | true | Allow `EVAL`, `SCRIPT LOAD` and `EVALSHA`. Set to false for servers that only allow `EVAL` for scripting |
| `TimeProvider`, `JsonOptions` | System clock, web defaults | Use UTC and synchronize clocks across hosts |

The `DelayQ` meter and activity source expose counters, handler duration, scheduling lag and correlated producer/consumer spans. See the [options](src/DelayQ/DelayQueueOptions.cs) and [telemetry](src/DelayQ/Internal/DelayQueueTelemetry.cs).

## Upgrade an existing queue

1. Stop old workers before starting this code. Keep the old key prefix, queue name, consumer group and JSON contract. Existing messages without a delivery ID are supported. Missing groups are rebuilt at `0-0` and may redeliver retained history from older versions.
2. `StreamMaxLength` and `ScanLockExpiry` remain for source compatibility. Workers no longer trim unconfirmed entries by length or use a scan lock. Review memory limits and retained history before switching.
3. Keep the existing `rdq:orders:delay`, `rdq:orders:payloads`, `rdq:orders:ready` and `rdq:orders:dlq` keys. The new `rdq:orders:inflight` hash tracks all ready and pending versions of each ID. Allow access to it and include it in migrations. Pre-upgrade stream entries are indexed when first delivered or reclaimed. Drain old unread and pending work before enabling manual replay.
4. Enabling [hash tags](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/#hash-tags) changes the pattern to `rdq:{orders}:*`. Drain or migrate all five keys, including pending work and dead letters, before switching all processes together. No keys are copied automatically.
5. Check permissions with the service account. Redis 7+ can preflight key commands inside Lua. Older servers need complete grants before rollout. The default script cache recovers after a server cache reset. Use `UseScriptCache = false` for EVAL-only accounts.
6. On .NET 11 a failed background service can also surface through [Host.StopAsync or RunAsync](https://learn.microsoft.com/dotnet/core/compatibility/extensions/11/ihost-runasync-stopasync-throw-backgroundservice-failure). Record the original worker failure during shutdown.

## Build and test

Use the .NET 11 SDK for all four targets and for release packages. The .NET 10 SDK builds the three older targets and the sample for .NET 10.

```sh
dotnet build DelayQ.sln -c Release
dotnet test tests/DelayQ.Tests -c Release --no-build
pwsh -File tests/run-redis.ps1 -NoBuild
pwsh -File tests/run-redis.ps1 -NoBuild -Tag 5.0-alpine
pwsh -File tests/run-redis.ps1 -NoBuild -Cluster
pwsh -File tests/run-redis.ps1 -NoBuild -Permissions
pwsh -File tests/run-redis.ps1 -NoBuild -ScriptCache
pwsh -File tests/run-redis.ps1 -NoBuild -Benchmark
```

Use the .NET 8, 9, 10 and 11 runtimes for the full matrix. Unit tests run without Redis. The script requires PowerShell 7.3+ and Docker. It starts one disposable server per invocation on a random loopback port and removes it afterwards. Do not point `DELAYQ_TEST_REDIS_PORT` at a shared instance.

The default suite skips the special modes. `-Cluster` uses one Redis 7+ node owning all slots and does not simulate multi-node failover. `-Permissions` creates restricted accounts on Redis 7+. `-ScriptCache` clears only the disposable server's Lua cache while a handler is active. `-Benchmark` runs on the highest target and verifies queue state before reporting medians. See [benchmark workloads and metrics](docs/benchmarks.md).

[MIT license](LICENSE)
