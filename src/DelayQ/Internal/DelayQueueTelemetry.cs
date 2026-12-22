using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace DelayQ.Internal;

internal static class DelayQueueTelemetry
{
    private static readonly ActivitySource Source = new("DelayQ");
    private static readonly Meter Meter = new("DelayQ");
    public static readonly Counter<long> Enqueued = Meter.CreateCounter<long>("delayq.enqueued");
    public static readonly Counter<long> Processed = Meter.CreateCounter<long>("delayq.processed");
    public static readonly Counter<long> Failed = Meter.CreateCounter<long>("delayq.failed");
    public static readonly Counter<long> Retried = Meter.CreateCounter<long>("delayq.retried");
    public static readonly Counter<long> Reclaimed = Meter.CreateCounter<long>("delayq.reclaimed");
    public static readonly Counter<long> DeadLetters = Meter.CreateCounter<long>("delayq.dead_letters");
    public static readonly Histogram<double> HandlerDuration = Meter.CreateHistogram<double>("delayq.handler.duration", "s");
    public static readonly Histogram<double> ScheduleLag = Meter.CreateHistogram<double>("delayq.schedule.lag", "s");

    public static KeyValuePair<string, object?> Queue(string name) => new("messaging.destination.name", name);

    public static Activity? Start(string name, ActivityKind kind, string queue, string? parent = null)
    {
        var activity = Source.StartActivity(name, kind, parent);
        activity?.SetTag("messaging.destination.name", queue);
        activity?.SetTag("messaging.system", "redis");
        return activity;
    }
}
