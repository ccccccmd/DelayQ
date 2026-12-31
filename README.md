<p align="center"><a href="https://ccccccmd.github.io/DelayQ/"><img src="delayq-logo.png" width="76" height="76" alt=""></a></p>
<h1 align="center">DelayQ</h1>
<p align="center">Redis-backed delay queues for .NET 8, 9, 10 and 11.</p>
<p align="center">
  <a href="https://www.nuget.org/packages/DelayQ/"><img src="https://img.shields.io/nuget/v/DelayQ.svg?label=NuGet" alt="NuGet"></a>
  <a href="https://github.com/ccccccmd/DelayQ/actions/workflows/ci.yml"><img src="https://github.com/ccccccmd/DelayQ/actions/workflows/ci.yml/badge.svg?branch=main" alt="DelayQ CI"></a>
</p>
<p align="center">
  <a href="README.zh-CN.md" lang="zh-CN">简体中文</a> ·
  <a href="https://ccccccmd.github.io/DelayQ/">Website</a> ·
  <a href="#quick-start">Quick start</a> ·
  <a href="samples/WorkerServiceSample">Worker sample</a> ·
  <a href="https://github.com/ccccccmd/DelayQ/releases/tag/v1.0.0">Release notes</a> ·
  <a href="LICENSE">MIT</a>
</p>

Schedule a payment check for 30 minutes after checkout. If the customer pays early, cancel the check by message ID. If a worker exits before it acknowledges the message, another worker can take over.

[Follow an order](https://ccccccmd.github.io/DelayQ/#demo) through a timeout, early payment, retry or worker crash. To see the logs against a running Redis instance, try the [Worker sample](#quick-start).

[Multiple queues](#multiple-queues) · [Delivery and recovery](#delivery-and-recovery) · [Settings](#settings) · [Upgrade guide](#upgrade-an-existing-queue) · [Benchmarks](docs/benchmarks.md) · [Changelog](CHANGELOG.md)

## Architecture

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="diagram/architecture.svg">
  <img src="diagram/architecture.light.svg" width="100%" alt="A producer schedules messages in Redis. A worker moves due messages to the ready stream, reads new entries or reclaims idle ones, and runs the handler. Successful deliveries are acknowledged. Failures are rescheduled or sent to dead letters for manual replay.">
</picture>

The producer stores messages in a Redis hash and due times in a sorted set. A Lua script moves due messages to a Redis Stream. Workers renew active leases and reclaim idle entries after a crash. [Delivery is at least once](#delivery-and-recovery), so handlers must be idempotent.

## Quick start

With Docker and the .NET 10 or 11 SDK, run the [sample](samples/WorkerServiceSample) from the repository root. It references the library in this checkout and uses a disposable Redis instance.

```sh
docker run --rm -d --name delayq-sample -p 127.0.0.1:16379:6379 redis:7.4-alpine
dotnet run --project samples/WorkerServiceSample --no-launch-profile -- --ConnectionStrings:Redis=127.0.0.1:16379
```

Look for `Cancel order-002 → SUCCESS` and three attempts for `fail-me`. The handler throws twice, then succeeds. Press Ctrl+C to stop the worker and run `docker stop delayq-sample` to remove the container.

### Register a queue in your app

Install [DelayQ 1.0.0](https://www.nuget.org/packages/DelayQ/1.0.0) from your Worker Service project directory. If you use an earlier source build, review the [breaking changes](CHANGELOG.md#breaking-changes) before upgrading.

```sh
dotnet add package DelayQ --version 1.0.0
```

Set `ConnectionStrings__Redis` to an isolated Redis 5.0+ database with Streams and Lua, or use a unique key prefix for each environment.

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

Inject `IDelayQueue<OrderTimeout>` as `queue`. Once Redis is connected, you can enqueue messages before hosted services start.

```csharp
string id = await queue.EnqueueAsync(new OrderTimeout("A42"), TimeSpan.FromMinutes(30), "timeout-A42");
// In the payment callback, use the ID saved at checkout.
bool cancelled = await queue.CancelAsync(id);
await queue.EnqueueBatchAsync([
    (new OrderTimeout("B12"), TimeSpan.FromMinutes(10)),
    (new OrderTimeout("C07"), TimeSpan.FromMinutes(20))
]);
```

## Multiple queues

Call `AddQueue<TMessage, THandler>()` per queue or scan an assembly for public, concrete handlers. Here the order queue runs up to four handlers at once. Each discovered queue runs up to two.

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

### Registration and defaults

Scanning uses the message type's simple name as the queue name. Explicit registrations take precedence within one `AddDelayQ` call, regardless of order. A scan fails if it tries to register a type from an earlier call. For several queues of one type, name and register each explicitly.

DelayQ applies `q.MaxConcurrency` and `q.MaxRetries` first, then runs `ConfigureDefaults` callbacks in order. The queue's callback runs last. Inside a callback, edit the options `o`. Changing the builder `q` throws an exception.

The [Worker sample](samples/WorkerServiceSample/Program.cs) looks up [overrides](samples/WorkerServiceSample/appsettings.json) by message type. `DelayQ:Queues:OrderMessage` sets the queue name to `order-timeout`. Unknown options and unmatched message types prevent startup.

Handlers need a public constructor or a registered factory. Injecting the handler's own `IDelayMessageHandler<T>` alias creates a cycle. Explicit registration avoids scanning. Full trimming and Native AOT remain unverified.

### Connections and concurrency

With `UseRedis`, queues in one `AddDelayQ` call share a private connection. Each root container opens it on first use and disposes it on shutdown. A failed connection can prevent startup. To share the application's unkeyed `IConnectionMultiplexer` singleton across calls, omit `UseRedis`.

`MaxConcurrency` applies per queue and replica. Ten queues set to four can run 40 handlers at once in one process.

## Choose a deployment

`AddQueue` and scanning register both roles. To split them, use `q.AddProducer<TMessage>()` in the API and `q.AddConsumer<TMessage, THandler>()` in the worker. Match the queue name, key prefix, consumer group and JSON settings across processes.

The original `AddDelayQueue`, `AddDelayQueueProducer` and `AddDelayQueueConsumer` methods still work. Here each process supplies its own `IConnectionMultiplexer` through dependency injection.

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

Resolve services by queue name when several queues match a message type and role. A single match allows unkeyed injection.

```csharp
var producer = provider.GetRequiredKeyedService<IDelayQueue<OrderTimeout>>("order-timeout-quickstart");
var admin = provider.GetRequiredKeyedService<IDelayQueueAdmin<OrderTimeout>>("order-timeout-quickstart");
var stats = await admin.GetStatisticsAsync();
var page = await admin.GetDeadLettersAsync(count: 25);
```

## Delivery and recovery

A worker can crash after closing an order but before acknowledging the message. Another worker can run the handler again. Make the update conditional on the order still awaiting payment.

All replicas of a queue must share one consumer group. A conflicting group stops processing. Use separate queues for independent subscribers.

### Rescheduling and cancellation

| Action | Result |
| --- | --- |
| Reuse a scheduled `MessageId` | The new payload and due time replace the old ones. |
| Reuse it after the message reaches the stream | The earlier handler can still run. It cannot overwrite or delete the new schedule. If it fails, the worker records a dead letter with reason `superseded`. |
| Call `CancelAsync("timeout-A42")` | The call returns `true` only if it removed a schedule. Deliveries already in the stream can still run. |
| Retry a failed delivery | The worker schedules the original payload before acknowledging the failed attempt. Retries keep the `DeliveryId`. Each new enqueue or replay gets a new one. |

`EnqueueBatchAsync` generates IDs and writes in chunks. Failure or cancellation can leave earlier chunks in Redis. For safe resubmission, use individual `EnqueueAsync` calls with stable business IDs and idempotent handlers.

### Interrupted work

The reader verifies ownership before handing off each batch. New and reclaimed messages share handler slots. Losing a lease triggers the handler's cancellation token. Shutdown leaves interrupted deliveries pending for recovery.

Size Redis for the backlog and dead letters. Persistence, failover and eviction settings affect delivery. Check queue key types and permissions. A Lua error does not undo successful commands.

### Queue statistics and dead letters

`GetReadyCountAsync` counts unread entries. `GetStatisticsAsync` reports entries awaiting acknowledgement in `PendingCount`. Both calls propagate Redis errors. Without [group lag](https://redis.io/docs/latest/commands/xinfo-groups/), DelayQ counts unread entries in pages up to a fixed stream ID. Poll less often on large backlogs.

`GetDeadLettersAsync` returns the oldest entries first. Pass the last `EntryId` as `afterId` for the next page. Restrict access to raw payloads.

- `ReplayAsync(entryId)` starts a new delivery and removes the dead letter. It returns `false` if the entry is missing, the payload is invalid or the message ID is still active.
- `DeleteDeadLetterAsync(entryId)` permanently removes that entry.

## Settings

| Option | Default | Behavior |
| --- | --- | --- |
| `QueueName`, `KeyPrefix` | Message type name, `rdq` | Use a unique physical queue for each payload contract |
| `ConsumerGroup`, `ConsumerName` | `default-group`, machine name | Worker names receive a unique suffix |
| `PollingInterval`, `ConsumePollingInterval` | 1 s, inherits scan interval | An earlier deadline shortens the scan wait. A local move wakes the reader. Polling covers other workers |
| `ScanBatchSize`, `EnqueueBatchSize` | 200 each | At most 1,000 items per script |
| `MaxBatchPayloadBytes` | 1 MiB | Soft limit per enqueue, scan or handoff script. Larger messages are handled individually |
| `ConsumeBatchSize`, `MaxConcurrency` | 10, processor count | The initial read uses free handler slots. Ownership transfers use batches of at most 64 entries |
| `PelClaimAfter`, `PelClaimInterval` | 60 s, 30 s | Workers renew leases at one third of `PelClaimAfter`, about every 20 s by default. Allow for Redis and process pauses |
| `MaxRetries`, `RetryBaseDelay`, `RetryMaxDelay` | 3, 5 s, 1 day | Exponential backoff. Zero retries routes the first failure to dead letters |
| `UseRetryJitter`, `RetryDelayProvider` | false, null | Jitter picks 50% to 100% of the capped delay. A custom policy receives the retry number starting at 1 and the exception. Return `null` to stop |
| `UseClusterHashTag` | false | Enable before using a new Redis Cluster queue |
| `UseScriptCache` | true | The client reloads scripts after a cache reset. Allow `EVAL`, `SCRIPT LOAD` and `EVALSHA`. Set to false for EVAL-only accounts |
| `TimeProvider`, `JsonOptions` | System clock, web defaults | Use UTC and synchronize clocks across hosts |

The `DelayQ` meter and activity source expose counters, handler duration, scheduling lag and correlated producer/consumer spans. See the [options](src/DelayQ/DelayQueueOptions.cs) and [telemetry](src/DelayQ/Internal/DelayQueueTelemetry.cs).

## Upgrade an existing queue

Read the [breaking changes](CHANGELOG.md#breaking-changes) before upgrading. **Stop all old workers for a queue before starting 1.0.0 workers.**

1. Keep the queue name, key prefix, consumer group and JSON settings. DelayQ can read messages without a `DeliveryId`. If the group is missing, workers recreate it at `0-0` and can redeliver retained history.
2. Check Redis memory limits. Workers delete acknowledged entries and never trim unacknowledged work by length. They no longer use a scan lock. `StreamMaxLength` and `ScanLockExpiry` have no effect.
3. For the `orders` queue, keep `rdq:orders:delay`, `rdq:orders:payloads`, `rdq:orders:ready` and `rdq:orders:dlq`. Grant access to `rdq:orders:inflight`, a new hash tracking ready and pending entries by message ID.
4. Test the service account before rollout. Redis 7 and later can check command permissions inside Lua. On older servers, verify each operation with the account's actual grants.
5. Enabling [Cluster hash tags](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/#hash-tags) changes the keys to `rdq:{orders}:*`. Drain or migrate all five keys, including pending work and dead letters, before switching all processes together. DelayQ does not copy keys.
6. Start the new workers. They add old entries to `inflight` on first read or reclaim. Drain old unread and pending entries before enabling manual replay.

On .NET 11, [Host.StopAsync or RunAsync](https://learn.microsoft.com/dotnet/core/compatibility/extensions/11/ihost-runasync-stopasync-throw-backgroundservice-failure) can rethrow a background service exception during shutdown. Log the original worker error.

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

Install all four runtimes to test every target. Unit tests run without Redis. The script requires PowerShell 7.3 or later and Docker. Each invocation starts a disposable Redis container on a random loopback port and removes it on exit. Never point `DELAYQ_TEST_REDIS_PORT` at a shared instance.

Run each of these checks separately.

| Flag | What the script tests |
| --- | --- |
| `-Cluster` | One node owns all slots on Redis 7 or later. This test does not cover multi-node failover. |
| `-Permissions` | Restricted accounts on Redis 7 or later. |
| `-ScriptCache` | Recovery after the script clears the disposable server's Lua cache while a handler is running. |
| `-Benchmark` | [Throughput and recovery](docs/benchmarks.md) on the highest target. The tests verify queue state before reporting medians. |

## Contributing

See [Contributing](CONTRIBUTING.md) for the test matrix and pull request checklist. Read the [security policy](SECURITY.md) before reporting a vulnerability.

[Website development](docs/website.md) · [Release process](docs/releasing.md) · [Code of conduct](CODE_OF_CONDUCT.md) · [MIT license](LICENSE)
