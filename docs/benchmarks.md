# DelayQ benchmarks

These opt-in tests measure three parts of the queue separately. Use them to compare changes on the same machine. The handler does no external I/O and the Redis container runs without persistence.

## Run locally

Use Docker, PowerShell 7.3+ and the .NET 11 or 10 SDK. Run from the repository root. The [test script](../tests/run-redis.ps1) selects the highest target available to that SDK and starts a fresh Redis container on a random loopback port for each invocation.

```powershell
dotnet build DelayQ.sln -c Release
pwsh -File tests/run-redis.ps1 -NoBuild -Benchmark -Tag 7.4-alpine
pwsh -File tests/run-redis.ps1 -NoBuild -Benchmark -Tag 5.0-alpine
```

Run one benchmark at a time. The script prints the results and writes a TRX report under `tests/DelayQ.Tests/obj/test-results/`. The [workloads](../tests/DelayQ.Tests/ThroughputTests.cs) check message IDs or delivery counts and Redis state. There is no fixed throughput threshold.

## Workloads

| Test | Input | Measurement |
| --- | --- | --- |
| Batch enqueue and drain | 300 × 128 B with 2 slots, 1,500 × 128 B with 16 slots, then 1,000 × 4 KiB with 16 slots | Warm up with 150 messages. Report the median of five runs per configuration. Verify each message was processed once in this run and the queue drained. |
| Producer only | 1,000 × 4 KiB, alternating chunks of 200 and 32 | Warm up once per chunk size. Report the median, minimum and maximum of 11 runs. Verify that the schedule and payload hash contain the same IDs. |
| Recovery | 1,000 pending entries idle for ten minutes and one fresh entry, with one handler slot | Warm up once. Report the median of three runs. Check when the fresh message gets a turn and verify all 1,001 deliveries. |

## Interpret the output

| Field | Meaning |
| --- | --- |
| `enqueue/s` | Messages per second during the batch enqueue call, including serialization. |
| `drain/s`, `drain_ms` | Processing rate and elapsed time from host startup until the payload hash is empty, including the 5 ms polling interval. |
| `drain_input_B/msg` | Bytes received by Redis per message during drain, including polling requests. Initial enqueue traffic is excluded. |
| `fresh_position`, `fresh_ms` | One-based position and elapsed time until the fresh message reaches the handler during recovery. |
| `drain_output_B` | Total bytes sent by Redis during recovery, including pending lists and message bodies. |

The byte counters come from Redis `INFO stats` and cover the whole server. Keep the container isolated. To compare revisions, pin the SDK, runtime, Redis image and test code, alternate run order and report the spread as well as the median. Network latency, persistence and real handler work can change the results.
