# DelayQ benchmarks

Compare enqueue rates, processing time and recovery on the same machine. The handler does no external I/O. Redis runs without persistence.

## Run locally

Use Docker, PowerShell 7.3 or later and the .NET 10 or 11 SDK. Run one command at a time from the repository root.

```powershell
dotnet build DelayQ.sln -c Release
pwsh -File tests/run-redis.ps1 -NoBuild -Benchmark -Tag 7.4-alpine
pwsh -File tests/run-redis.ps1 -NoBuild -Benchmark -Tag 5.0-alpine
```

The [script](../tests/run-redis.ps1) runs the highest target the SDK supports against a fresh Redis container on a random loopback port. It prints results and writes a TRX report under `tests/DelayQ.Tests/obj/test-results/`. The [tests](../tests/DelayQ.Tests/ThroughputTests.cs) check correctness without imposing a minimum throughput.

## Workloads

| Test | Input | Verification |
| --- | --- | --- |
| Batch enqueue and drain | 300 × 128 B with 2 slots, 1,500 × 128 B with 16 slots, then 1,000 × 4 KiB with 16 slots | Each message reaches the handler once in this run. The queue drains. |
| Producer only | 1,000 × 4 KiB, alternating chunk sizes of 200 and 32 | The sorted set and payload hash contain the same 1,000 IDs. |
| Recovery | One slot, 1,000 pending entries with ten minutes of simulated idle time and one new entry | The test records the new message's position and verifies all 1,001 deliveries. |

The batch test warms up with 150 messages and reports the median of five runs per configuration. The other tests discard one warm-up per configuration. Recovery reports the median of three runs. The producer test reports the median, minimum and maximum of 11 runs per chunk size.

## Interpret the output

| Field | Meaning |
| --- | --- |
| `enqueue/s` | Messages per second during the batch enqueue call, including serialization. |
| `drain_ms` | Time from `host.StartAsync()` until the test finds the payload hash empty. The test checks every 5 ms. |
| `drain/s` | Messages processed per second over that interval in the batch test. |
| `drain_input_B/msg` | Bytes received by Redis per message during drain, including polling requests. Initial enqueue traffic is excluded. |
| `fresh_position`, `fresh_ms` | The new message's one-based delivery position and time to reach the handler after host startup. |
| `drain_output_B` | Total bytes sent by Redis during recovery, including pending lists and message bodies. |

Redis `INFO stats` counts all server traffic. Keep the container isolated. Compare revisions with the same SDK, runtime, Redis image and test code. Alternate run order and report the spread alongside the median. Network latency, persistence and handler I/O affect production throughput.
