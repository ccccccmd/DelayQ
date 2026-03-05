using StackExchange.Redis;

namespace DelayQ.Internal;

/// <summary>
/// Simple registry that bridges the DelayQueueService (which loads Lua scripts)
/// with the DelayQueueProducer (which uses them). Keyed by queue name.
/// Thread-safe: uses ConcurrentDictionary under the hood.
/// </summary>
internal static class LuaScriptHolder
{
    private static readonly System.Collections.Concurrent.ConcurrentDictionary<string, (LoadedLuaScript Enqueue, LoadedLuaScript Cancel)>
        _scripts = new();

    public static void Register(string queueName, LoadedLuaScript enqueue, LoadedLuaScript cancel)
        => _scripts[queueName] = (enqueue, cancel);

    public static (LoadedLuaScript Enqueue, LoadedLuaScript Cancel) Get(string queueName)
    {
        if (_scripts.TryGetValue(queueName, out var scripts))
            return scripts;

        throw new InvalidOperationException(
            $"[DelayQ] Lua scripts for queue '{queueName}' not loaded yet. " +
            $"Ensure IHostedService has started before calling IDelayQueue methods. " +
            $"Did you call AddDelayQueueConsumer?");
    }
}
