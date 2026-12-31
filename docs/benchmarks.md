# DelayQ benchmarks

Compare enqueue rates, processing time and recovery on the same machine. The handler does no external I/O. Redis runs without persistence.

## Local results · 本地实测

On 2026-12-31 we ran [`c69d700`](https://github.com/ccccccmd/DelayQ/commit/c69d7003da3dbf38f3c3a469caacd43da9a80220) in Release mode. The [1.0.0 tag](https://github.com/ccccccmd/DelayQ/tree/v1.0.0) uses the same library and benchmark code. The Windows 11 host had an Intel Core i7-1360P and 32 GiB of RAM. The client used .NET SDK 11.0.101 and runtime 11.0.1. Docker Engine 29.10.2 ran in WSL with 16 logical CPUs and 15.4 GiB of memory available. Each test suite used its own Redis container, a random host loopback port, a memory-backed data directory and no persistence.

We ran Redis versions in the order 5, 7, 7, 5, 5, 7. All 18 tests passed. Results show the median of three run medians for each version. Ranges are the lowest and highest of those **three medians**. A drain includes host startup and final polling. It measures the whole batch, so it cannot tell you the latency of an individual message.

本机 Windows 11 上运行 .NET 11 客户端，Redis 在 WSL 的 Docker 临时容器中运行。每个版本跑三轮，表中取三轮中位数的中位数，括号内为三轮中位数的范围。消费速率包含启动 Worker 和轮询清空的开销，处理器没有外部 I/O。生产环境还要计入业务耗时、网络往返和持久化成本。

### Batch enqueue and drain · 批量入队与消费

| Redis | Messages × payload | Slots | Enqueue/s | Drain/s | Drain time (ms) |
| --- | --- | ---: | ---: | ---: | ---: |
| 5.0.14 | 300 × 128 B | 2 | 6,190 (5,679–6,222) | 336 (251–467) | 892.3 |
| 5.0.14 | 1,500 × 128 B | 16 | 19,804 (19,144–20,463) | 2,408 (2,014–2,548) | 623.0 |
| 5.0.14 | 1,000 × 4 KiB | 16 | 12,631 (8,057–14,744) | 1,689 (1,269–1,887) | 591.9 |
| 7.4.12 | 300 × 128 B | 2 | 5,896 (5,733–6,061) | 334 (267–395) | 897.3 |
| 7.4.12 | 1,500 × 128 B | 16 | 22,093 (21,661–23,342) | 3,159 (1,993–3,457) | 474.9 |
| 7.4.12 | 1,000 × 4 KiB | 16 | 15,880 (12,945–23,113) | 2,923 (1,700–3,199) | 342.1 |

### Producer only · 仅生产者

Each batch contained 1,000 messages of 4 KiB each. The producer awaited each chunk. On this host, chunks of 200 delivered higher rates than chunks of 32 in all six runs.

| Redis | 200 messages per chunk (enqueue/s) | 32 messages per chunk (enqueue/s) |
| --- | ---: | ---: |
| 5.0.14 | 16,952 (11,470–23,491) | 3,480 (2,501–3,866) |
| 7.4.12 | 20,285 (12,644–20,443) | 2,751 (2,463–3,126) |

### Backlog recovery · 积压恢复

With one processing slot, the median position of a fresh message was second in all six runs. The 1,000 pending messages already met the idle threshold before startup. The clock starts when the host starts, after the new message has reached the stream.

| Redis | Fresh message position | Time to handler (ms) | All 1,001 drained (ms) |
| --- | ---: | ---: | ---: |
| 5.0.14 | 2 | 13.2 (11.0–16.3) | 3,746.1 (2,523.2–5,050.9) |
| 7.4.12 | 2 | 7.6 (6.6–10.0) | 2,261.5 (2,118.1–3,088.3) |

在单并发、1,000 条已满足接管条件的积压消息下，新消息在六轮中的处理顺序中位数均为第 2。计时从宿主启动开始，不含等待接管阈值的时间。各轮波动较大，这组数据只用于复现实验和估算量级。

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
