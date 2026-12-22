# Changelog

## 1.0.0

DelayQ's first stable release targets .NET 8, 9, 10 and 11. It requires Redis 5.0 or later with Streams and Lua. Delivery is at least once, so handlers must tolerate redelivery.

For a new application, follow the [quick start](README.md#quick-start). If you already run DelayQ from an earlier source build, review the [breaking changes](#breaking-changes) and [upgrade steps](#upgrade-steps) before switching workers.

### What's included

- **Scheduling and delivery.** Schedule, reschedule or cancel delayed messages. Workers move due messages to a Redis Stream, renew active leases and reclaim abandoned work. Retries preserve the original payload.
- **Queue registration.** Register producers and workers together or separately. One `AddDelayQ` call can share a Redis connection across multiple queues, apply defaults, override individual settings and discover public handlers.
- **Recovery and monitoring.** Inspect queue statistics, replay or delete dead letters, and collect metrics and traces. A late completion cannot overwrite a newer schedule for the same message ID.
- **Redis operations.** Bounded batches limit the work per script. Script caching and local wake-ups reduce Redis traffic and polling delays. Optional hash tags keep each queue's keys in one Redis Cluster slot.

The [Worker sample](samples/WorkerServiceSample) reads `DelayQ:Defaults` and optional `DelayQ:Queues:<MessageType>` overrides at startup. Unknown settings and unmatched message types stop sample startup.

### Breaking changes

These changes affect deployments based on earlier source builds. Both `AddDelayQueue<TMessage, THandler>` overloads and the `IDelayQueue<T>` and `IDelayMessageHandler<T>` method signatures are unchanged. Adopting `AddDelayQ` is optional.

**Stop all old workers for a queue before starting 1.0.0 workers.** The two implementations handle pending messages and cleanup differently.

| Area | What changes | What to check |
| --- | --- | --- |
| Registration | Duplicate physical queues, invalid options and self-referencing handlers can now fail at registration. Options are captured at registration. | Finish configuration inside the callbacks. Register a concrete handler or supply its factory. |
| Multiple queues | Each named queue gets its own worker when consumption is enabled. Unkeyed resolution throws if more than one queue matches the requested role and message type. | Give each queue a distinct name and resolve it with `GetRequiredKeyedService` or `[FromKeyedServices]`. When adopting scanning, put explicit overrides in the same `AddDelayQ` call. A scan that would register a previously registered type fails. |
| Redis connection | `AddDelayQueue(redis, ...)` now uses the supplied instance even when the host has a different default connection. | Check the endpoint and database. To reuse the host's unkeyed singleton, omit the instance argument and omit `UseRedis` when using the builder. |
| Consumer groups | Workers stop on conflicting groups. A missing group starts at `0-0` instead of the end of the stream, so retained history can run again. | Keep one group per physical queue and make handlers idempotent. `ConsumerName` is now a prefix. Update monitoring that matches exact consumer names. |
| Stream retention | Workers delete entries after acknowledgement. `StreamMaxLength` and `ScanLockExpiry` are still accepted but have no effect. | Store audit history separately and size Redis for the backlog. Unconfirmed entries are no longer trimmed by length. |
| Counts and errors | `GetReadyCountAsync` counts unread entries for the configured group. Ready and dead-letter counts now surface Redis failures that previously returned zero. | Update alerts, handle Redis errors and read `PendingCount` from the result of `IDelayQueueAdmin<T>.GetStatisticsAsync()` for unacknowledged work. |
| Batch enqueue | `EnqueueBatchAsync` writes bounded batches. Earlier batches may already be stored if enumeration, serialization or cancellation interrupts a later batch. | Avoid blindly retrying the entire input. Use individual enqueues with stable message IDs when resubmitting schedules. |
| Retries | Retries keep the original serialized payload. The default maximum retry delay is now one day. | Persist handler changes separately and set `RetryMaxDelay` explicitly if longer delays are required. |

### Upgrade steps

1. Record the current queue name, key prefix, consumer group and JSON settings. Preserve them when switching to scanning, which defaults to the message type's simple name. Existing messages without a `DeliveryId` remain readable.
2. Check Redis permissions for the new `rdq:<queue>:inflight` hash and commands including `XDEL`, `XINFO`, `XPENDING` and `XCLAIM`. Default script caching needs `EVAL`, `SCRIPT LOAD` and `EVALSHA`. Set `UseScriptCache = false` for EVAL-only accounts.
3. If changing the key prefix or enabling Cluster hash tags, drain or migrate all queue data before switching producers and workers together. DelayQ does not copy keys automatically. See the [upgrade guide](README.md#upgrade-an-existing-queue).
4. Stop old workers, verify the existing group and start the new workers. Let them drain pre-upgrade unread and pending entries before enabling manual dead-letter replay.

### Building from source

Use the .NET 11 SDK to build the full `DelayQ.1.0.0.nupkg` package. The .NET 10 SDK builds the .NET 8, 9 and 10 targets only. The [integration tests](README.md#build-and-test) and [throughput benchmarks](docs/benchmarks.md) use disposable Redis containers.
