# Changelog

## 1.0.0

DelayQ's first stable release supports .NET 8, 9, 10 and 11. It requires Redis 5.0 or later with Streams and Lua. Delivery is at least once, so handlers must tolerate redelivery.

For a new application, follow the [quick start](README.md#quick-start). If you run an earlier source build, read the [breaking changes](#breaking-changes) and [upgrade steps](#upgrade-steps) first.

### What's included

- Producers can schedule, reschedule or cancel messages. A late handler cannot overwrite a newer schedule for the same message ID.
- Workers move due messages to a Redis Stream, renew active leases and reclaim abandoned work. Retries keep the original payload.
- `AddDelayQ` registers producers and workers together or separately. Queues in one call can share a Redis connection and defaults. You can override settings per queue or scan an assembly for public handlers.
- `IDelayQueueAdmin<T>` reports queue statistics and lets you inspect, replay or delete dead letters. The `DelayQ` meter and activity source expose metrics and traces.
- Each enqueue or scan script processes a bounded batch. Workers cache scripts and wake the local reader when messages become ready. Optional hash tags keep each queue's keys in one Redis Cluster slot.

The [Worker sample](samples/WorkerServiceSample) reads `DelayQ:Defaults` and optional `DelayQ:Queues:<MessageType>` overrides at startup. It rejects unknown options and entries without a matching handler.

### Breaking changes

**Stop all old workers for a queue before starting 1.0.0 workers.** The two versions handle pending messages and cleanup differently.

You can keep both `AddDelayQueue<TMessage, THandler>` overloads. The method signatures on `IDelayQueue<T>` and `IDelayMessageHandler<T>` are unchanged. Switching to `AddDelayQ` is optional.

| Area | What changes | What to check |
| --- | --- | --- |
| Registration | DelayQ captures options at registration and checks for duplicate queues, invalid settings and handlers that depend on themselves. | Finish configuration inside the callbacks. Register a concrete handler or supply a factory. |
| Multiple queues | Each queue that consumes messages starts its own worker. Unkeyed resolution throws if several queues match the message type and role. | Give each queue a distinct name. Use `GetRequiredKeyedService` or `[FromKeyedServices]`. |
| Assembly scanning | A scan fails if it tries to register a message type from a previous call. | Put explicit overrides and the scan in the same `AddDelayQ` call. |
| Redis connection | `AddDelayQueue(redis, ...)` uses the supplied instance even if the host has a different default. | Check the endpoint and database. To reuse the host's unkeyed singleton, omit the instance argument or leave out `UseRedis` in the builder. |
| Consumer groups | Workers stop on conflicting groups. They recreate missing groups at `0-0`, so retained history can run again. | Use one group per physical queue and make handlers idempotent. Monitoring must treat `ConsumerName` as a prefix. |
| Stream retention | Workers delete entries after acknowledgement. They no longer trim unacknowledged entries by length. | Store audit history separately and size Redis for the backlog. `StreamMaxLength` and `ScanLockExpiry` have no effect. |
| Counts and errors | `GetReadyCountAsync` counts unread entries for the group. Both this method and `GetDeadLetterCountAsync` now propagate Redis errors that previously produced a zero count. | Update alerts and handle Redis errors. Read `PendingCount` from `GetStatisticsAsync` for unacknowledged work. |
| Batch enqueue | `EnqueueBatchAsync` writes in chunks. Earlier chunks can remain in Redis if enumeration, serialization or cancellation interrupts a later chunk. | Retrying the entire batch can create duplicates. For resubmission, use individual enqueues with stable message IDs. |
| Retries | Workers retry the original serialized payload. The default maximum retry delay is one day. | Persist handler changes separately. Set `RetryMaxDelay` if you need longer delays. |

### Upgrade steps

1. Keep the current queue name, key prefix, consumer group and JSON settings. Scanning uses the message type's simple name by default. Set `QueueName` explicitly if the existing name differs. DelayQ can read old messages without a `DeliveryId`.
2. Check Redis permissions for the new `rdq:<queue>:inflight` hash and commands including `XDEL`, `XINFO`, `XPENDING` and `XCLAIM`. Default script caching needs `EVAL`, `SCRIPT LOAD` and `EVALSHA`. Set `UseScriptCache = false` for EVAL-only accounts.
3. If changing the key prefix or enabling Cluster hash tags, drain or migrate all queue data before switching producers and workers together. DelayQ does not copy keys automatically. See the [upgrade guide](README.md#upgrade-an-existing-queue).
4. Stop old workers, verify the existing group and start the new workers. Let them drain old unread and pending entries before enabling manual dead-letter replay.

### Building from source

Use the .NET 11 SDK to build the full `DelayQ.1.0.0.nupkg` package. The .NET 10 SDK builds the .NET 8, 9 and 10 targets only. The [integration tests](README.md#build-and-test) and [throughput benchmarks](docs/benchmarks.md) use disposable Redis containers.
