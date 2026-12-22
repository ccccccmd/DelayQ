using System.Diagnostics;
using System.Globalization;
using DelayQ.Internal;
using StackExchange.Redis;
using Xunit;
using Xunit.Abstractions;

namespace DelayQ.Tests;

/// <summary>Opt in with tests/run-redis.ps1 -Benchmark. No absolute performance gate.</summary>
[Trait("Category", "Throughput")]
public sealed class ThroughputTests(ITestOutputHelper output) : RedisTest
{
    [RedisFact("Benchmark")]
    public async Task BatchEnqueueAndDrain_ReportsThroughputAfterCheckingEveryDelivery()
    {
        // Warm up the JIT and the connection before collecting equally sized samples.
        await MeasureAsync(150, 8, 128);
        foreach (var (count, concurrency, bytes) in new[] { (300, 2, 128), (1500, 16, 128), (1000, 16, 4096) })
        {
            var runs = new List<Sample>();
            for (var i = 0; i < 5; i++) runs.Add(await MeasureAsync(count, concurrency, bytes));
            double Median(Func<Sample, double> selector) => runs.Select(selector).Order().ElementAt(runs.Count / 2);
            output.WriteLine(FormattableString.Invariant(
                $"n={count} slots={concurrency} payload={bytes} enqueue/s={Median(r => r.Enqueued):F0} drain/s={Median(r => r.Drained):F0} drain_ms={Median(r => r.Milliseconds):F1} drain_input_B/msg={Median(r => r.InputBytes):F0}"));
        }
    }

    private sealed record Sample(double Enqueued, double Drained, double Milliseconds, double InputBytes);

    [RedisFact("Benchmark")]
    public async Task LargeBatchEnqueueOnly_ComparesChunkSizesWithNoWorker()
    {
        const int count = 1000;
        const int bytes = 4096;
        var padding = new string('a', bytes - 6);
        var messages = Enumerable.Range(0, count)
            .Select(i => (i.ToString("D6", CultureInfo.InvariantCulture) + padding, TimeSpan.Zero)).ToArray();
        var samples = new Dictionary<int, List<double>> { [200] = [], [32] = [] };

        // Alternate chunk sizes, with one warm-up per size. Verify both data structures outside the timer.
        for (var trial = 0; trial < 12; trial++)
        {
            foreach (var batch in trial % 2 == 0 ? new[] { 200, 32 } : new[] { 32, 200 })
            {
                var producer = new DelayQueueProducer<string>(Redis,
                    new DelayQueueOptions { QueueName = Name, EnqueueBatchSize = batch });
                var timer = Stopwatch.StartNew();
                await producer.EnqueueBatchAsync(messages);
                timer.Stop();
                Assert.Equal(count, await producer.GetDelayingCountAsync());
                Assert.Equal(count, await Db.HashLengthAsync(Keys.PayloadsHash));
                var scheduled = await Db.SortedSetRangeByRankAsync(Keys.DelayZSet);
                Assert.Equal(scheduled.Order(), (await Db.HashKeysAsync(Keys.PayloadsHash)).Order());
                Assert.Equal(2, await Db.KeyDeleteAsync([Keys.DelayZSet, Keys.PayloadsHash]));
                if (trial > 0) samples[batch].Add(count / timer.Elapsed.TotalSeconds);
            }
        }
        foreach (var (batch, rates) in samples)
        {
            rates.Sort();
            output.WriteLine(FormattableString.Invariant(
                $"producer_only={count} payload={bytes} chunk={batch} enqueue/s={rates[5]:F0} min={rates[0]:F0} max={rates[^1]:F0}"));
        }
    }

    [RedisFact("Benchmark")]
    public async Task RecoverBacklog_ReportsNewMessagePositionAndServerOutput()
    {
        const int count = 1000;
        await Db.StreamCreateConsumerGroupAsync(Keys.ReadyStream, Group, "0-0", createStream: true);
        var samples = new List<(int Position, double FirstMs, double DrainMs, long OutputBytes)>();
        for (var run = 0; run < 4; run++)
        {
            var hits = new int[count + 1];
            var order = 0;
            var freshPosition = 0;
            var freshMs = 0d;
            var timer = new Stopwatch();
            var host = Consumer((message, _) =>
            {
                var index = int.Parse(message.Payload, CultureInfo.InvariantCulture);
                hits[index]++;
                order++;
                if (index == count)
                {
                    freshPosition = order;
                    freshMs = timer.Elapsed.TotalMilliseconds;
                }
                return Task.CompletedTask;
            }, o =>
            {
                o.MaxConcurrency = 1;
                o.ConsumeBatchSize = count;
                o.PelClaimAfter = TimeSpan.FromMinutes(2);
                o.PelClaimInterval = TimeSpan.FromSeconds(10);
            });
            var queue = Queue(host);
            await queue.EnqueueBatchAsync(Enumerable.Range(0, count)
                .Select(i => (i.ToString(CultureInfo.InvariantCulture), TimeSpan.FromSeconds(-1))));
            var scanner = Scanner(count);
            Assert.Equal(count, (await scanner.ScanOnceAsync()).Moved);
            var abandoned = await Db.StreamReadGroupAsync(Keys.ReadyStream, Group, "abandoned", ">", count);
            Assert.Equal(count, abandoned.Length);
            await Task.WhenAll(abandoned.Select(e => Db.ExecuteAsync("XCLAIM", Keys.ReadyStream,
                Group, "abandoned", 0, e.Id, "IDLE", 600000, "JUSTID")));
            await queue.EnqueueAsync(count.ToString(CultureInfo.InvariantCulture), DateTimeOffset.UnixEpoch);
            Assert.Equal(1, (await scanner.ScanOnceAsync()).Moved);

            var before = await NetworkBytesAsync("total_net_output_bytes:");
            timer.Start();
            await host.StartAsync();
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
            while (await Db.HashLengthAsync(Keys.PayloadsHash) != 0)
                await Task.Delay(5, timeout.Token);
            timer.Stop();
            var bytes = await NetworkBytesAsync("total_net_output_bytes:") - before;
            await StopAndDisposeAsync(host);

            Assert.All(hits, n => Assert.Equal(1, n));
            Assert.Equal(0, await Db.HashLengthAsync(Keys.InFlightHash));
            Assert.Equal(0, await Db.StreamLengthAsync(Keys.ReadyStream));
            Assert.Equal(0, (await Db.StreamPendingAsync(Keys.ReadyStream, Group)).PendingMessageCount);
            Assert.Equal(0, await Db.StreamLengthAsync(Keys.DeadLetterStream));
            Assert.Equal(0, await Db.SortedSetLengthAsync(Keys.DelayZSet));
            if (run > 0) samples.Add((freshPosition, freshMs, timer.Elapsed.TotalMilliseconds, bytes));
        }
        double Median(Func<(int Position, double FirstMs, double DrainMs, long OutputBytes), double> selector)
            => samples.Select(selector).Order().ElementAt(1);
        output.WriteLine(FormattableString.Invariant(
            $"pending={count} slots=1 fresh_position={Median(s => s.Position):F0} fresh_ms={Median(s => s.FirstMs):F1} drain_ms={Median(s => s.DrainMs):F1} drain_output_B={Median(s => s.OutputBytes):F0}"));
    }

    private async Task<Sample> MeasureAsync(int count, int concurrency, int bytes)
    {
        var received = new int[count];
        var host = Consumer((message, _) =>
        {
            var index = int.Parse(message.Payload.AsSpan(0, 6), CultureInfo.InvariantCulture);
            Interlocked.Increment(ref received[index]);
            return Task.CompletedTask;
        }, o =>
        {
            o.MaxConcurrency = concurrency;
            o.ConsumeBatchSize = concurrency;
            o.PollingInterval = TimeSpan.FromMilliseconds(10);
            o.PelClaimAfter = TimeSpan.FromSeconds(30);
            o.PelClaimInterval = TimeSpan.FromSeconds(10);
        });
        var queue = Queue(host);
        var padding = new string('a', bytes - 6);
        var messages = Enumerable.Range(0, count)
            .Select(i => (i.ToString("D6", CultureInfo.InvariantCulture) + padding, TimeSpan.Zero)).ToArray();
        var timer = Stopwatch.StartNew();
        await queue.EnqueueBatchAsync(messages);
        var enqueued = count / timer.Elapsed.TotalSeconds;
        Assert.Equal(count, await queue.GetDelayingCountAsync());
        var before = await NetworkBytesAsync("total_net_input_bytes:");
        timer.Restart();
        await host.StartAsync();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        while (await Db.HashLengthAsync(Keys.PayloadsHash) != 0)
            await Task.Delay(5, timeout.Token);
        timer.Stop();
        var input = await NetworkBytesAsync("total_net_input_bytes:") - before;
        await host.StopAsync(timeout.Token);

        Assert.All(received, hits => Assert.Equal(1, hits));
        Assert.Equal(0, await Db.HashLengthAsync(Keys.InFlightHash));
        Assert.Equal(0, await Db.StreamLengthAsync(Keys.ReadyStream));
        Assert.Equal(0, (await Db.StreamPendingAsync(Keys.ReadyStream, Group)).PendingMessageCount);
        Assert.Equal(0, await queue.GetDelayingCountAsync());
        Assert.Equal(0, await queue.GetDeadLetterCountAsync());
        return new Sample(enqueued, count / timer.Elapsed.TotalSeconds, timer.Elapsed.TotalMilliseconds, (double)input / count);
    }

    private async Task<long> NetworkBytesAsync(string key)
    {
        var info = (await Db.ExecuteAsync("INFO", "stats")).ToString();
        var line = info.Split('\n').Single(l => l.StartsWith(key, StringComparison.Ordinal));
        return long.Parse(line.AsSpan(key.Length), CultureInfo.InvariantCulture);
    }
}
