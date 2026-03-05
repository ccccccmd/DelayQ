using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;

namespace DelayQ.Internal;

/// <summary>
/// IHostedService that orchestrates the ScanWorker and ConsumerWorker for a single queue.
/// Registered once per AddDelayQueueConsumer call.
/// </summary>
internal sealed class DelayQueueService<T> : BackgroundService
{
    private readonly IConnectionMultiplexer _redis;
    private readonly DelayQueueOptions _options;
    private readonly IDelayMessageHandler<T> _handler;
    private readonly ILogger<DelayQueueService<T>> _logger;

    public DelayQueueService(
        IConnectionMultiplexer redis,
        DelayQueueOptions options,
        IDelayMessageHandler<T> handler,
        ILogger<DelayQueueService<T>> logger)
    {
        _redis = redis;
        _options = options;
        _handler = handler;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // Yield to prevent blocking host.StartAsync() if initialization completes synchronously
        await Task.Yield();

        // Pre-load Lua scripts onto the Redis server for best performance
        var server = GetFirstServer();
        LoadedLuaScript fetchScript, enqueueScript, cancelScript;
        try
        {
            fetchScript = await LuaScript.Prepare(LuaScripts.FetchDueMessages).LoadAsync(server);
            enqueueScript = await LuaScript.Prepare(LuaScripts.EnqueueMessage).LoadAsync(server);
            cancelScript = await LuaScript.Prepare(LuaScripts.CancelMessage).LoadAsync(server);
        }
        catch (Exception ex)
        {
            _logger.LogCritical(ex, "[DelayQ:{Queue}] Failed to load Lua scripts. Service will not start.", _options.QueueName);
            return;
        }

        var keys = new RedisKeyHelper(_options.QueueName);

        var scanWorker = new ScanWorker(_redis, _options, keys, fetchScript, _logger);
        var consumerWorker = new ConsumerWorker<T>(_redis, _options, keys, _handler, _logger);

        // Store loaded scripts so the producer can reuse them (via IDelayQueue<T>)
        // The scripts are stored in the InternalHolder so the DI-registered producer can use them.
        LuaScriptHolder.Register(_options.QueueName, enqueueScript, cancelScript);

        _logger.LogInformation("[DelayQ:{Queue}] DelayQueueService starting.", _options.QueueName);

        // Run ScanWorker and ConsumerWorker concurrently
        await Task.WhenAll(
            scanWorker.RunAsync(stoppingToken),
            consumerWorker.RunAsync(stoppingToken));

        _logger.LogInformation("[DelayQ:{Queue}] DelayQueueService stopped.", _options.QueueName);
    }

    private IServer GetFirstServer()
    {
        foreach (var endpoint in _redis.GetEndPoints())
        {
            var server = _redis.GetServer(endpoint);
            if (server.IsConnected && !server.IsReplica)
                return server;
        }
        // Fallback to first endpoint (e.g., sentinel failover)
        return _redis.GetServer(_redis.GetEndPoints()[0]);
    }
}
