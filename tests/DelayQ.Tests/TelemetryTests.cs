using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using Xunit;

namespace DelayQ.Tests;

public sealed class TelemetryTests : RedisTest
{
    [RedisFact]
    public async Task SuccessAfterRetry_RecordsOnlyQueueTags_AndCorrelatesDeliveryWithEnqueue()
    {
        var metrics = new ConcurrentDictionary<string, long>();
        var tags = new ConcurrentBag<string>();
        var spans = new ConcurrentBag<Activity>();
        using var activities = new ActivityListener
        {
            ShouldListenTo = source => source.Name == "DelayQ",
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            SampleUsingParentId = (ref ActivityCreationOptions<string> _) => ActivitySamplingResult.AllData,
            ActivityStopped = a =>
            {
                if (a.GetTagItem("messaging.destination.name")?.ToString() == Name) spans.Add(a);
            }
        };
        ActivitySource.AddActivityListener(activities);

        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, l) =>
        {
            if (instrument.Meter.Name == "DelayQ") l.EnableMeasurementEvents(instrument);
        };
        void Record(Instrument instrument, long amount, ReadOnlySpan<KeyValuePair<string, object?>> observed)
        {
            if (observed.IsEmpty || observed[0].Value?.ToString() != Name) return;
            foreach (var tag in observed) tags.Add(tag.Key);
            metrics.AddOrUpdate(instrument.Name, amount, (_, n) => n + amount);
        }
        listener.SetMeasurementEventCallback<long>((i, value, t, _) => Record(i, value, t));
        listener.SetMeasurementEventCallback<double>((i, _, t, _) => Record(i, 1, t));
        listener.Start();

        var host = Consumer((msg, _) =>
            msg.RetryCount == 0 ? throw new InvalidOperationException() : Task.CompletedTask);
        await host.StartAsync();
        await Queue(host).EnqueueAsync("sensitive payload", TimeSpan.Zero, "sensitive-id");
        await UntilAsync(() => Task.FromResult(spans.Count >= 3));

        Assert.Equal(1, metrics["delayq.enqueued"]);
        Assert.Equal(1, metrics["delayq.failed"]);
        Assert.Equal(1, metrics["delayq.retried"]);
        Assert.Equal(1, metrics["delayq.processed"]);
        Assert.Equal(2, metrics["delayq.handler.duration"]);
        Assert.Equal(2, metrics["delayq.schedule.lag"]);
        Assert.All(tags, key => Assert.Equal("messaging.destination.name", key));
        var producer = Assert.Single(spans, s => s.Kind == ActivityKind.Producer);
        var consumers = spans.Where(s => s.Kind == ActivityKind.Consumer).ToList();
        Assert.Equal(2, consumers.Count);
        Assert.All(consumers, span => Assert.Equal(producer.Id, span.ParentId));
    }
}
