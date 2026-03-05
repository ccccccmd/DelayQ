using DelayQ;
using DelayQ.Internal;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;
using Xunit;

// Disable parallel test execution — tests share a Redis instance
[assembly: CollectionBehavior(DisableTestParallelization = true)]

namespace DelayQ.Tests;

/// <summary>
/// Integration tests against a local Redis instance.
/// Run with: dotnet test
/// </summary>
public class DelayQueueIntegrationTests : IAsyncLifetime
{
    private IConnectionMultiplexer _redis = null!;

    // Each test gets a unique queue name to prevent interference
    private string NewQueueName() => $"test-{Guid.NewGuid()}";

    public async Task InitializeAsync()
    {
        _redis = await ConnectionMultiplexer.ConnectAsync(
            "192.168.1.55:6379,password=ed4c39b015b0e46f074dbhWuEoUiZ02qWbp6d640999f25c68a932fef815,connectTimeout=5000");
    }

    public async Task DisposeAsync()
    {
        await _redis.CloseAsync();
        _redis.Dispose();
    }

    // ------------------------------------------------------------------
    // Test helper: build + start a host, clean up queue keys on dispose
    // ------------------------------------------------------------------

    private async Task<(IHost host, IDelayQueue<TestMessage> queue, Func<Task> cleanup)>
        BuildAndStartAsync(IDelayMessageHandler<TestMessage> handler, string queueName)
    {
        var options = BuildOptions(queueName);

        var builder = Host.CreateApplicationBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);

        builder.Services.AddSingleton(_redis);
        builder.Services.AddSingleton(handler);

        builder.Services.AddSingleton<IDelayQueue<TestMessage>>(sp =>
            new DelayQueueProducer<TestMessage>(sp.GetRequiredService<IConnectionMultiplexer>(), options));

        builder.Services.AddHostedService(sp =>
            new DelayQueueService<TestMessage>(
                sp.GetRequiredService<IConnectionMultiplexer>(),
                options,
                sp.GetRequiredService<IDelayMessageHandler<TestMessage>>(),
                sp.GetRequiredService<ILogger<DelayQueueService<TestMessage>>>()));

        var host = builder.Build();
        await host.StartAsync();

        // Give hosted service time to load Lua scripts onto Redis
        await Task.Delay(TimeSpan.FromMilliseconds(800));

        var queue = host.Services.GetRequiredService<IDelayQueue<TestMessage>>();

        async Task Cleanup()
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            try
            {
                await host.StopAsync(cts.Token);
            }
            catch
            {
                /* ignore shutdown errors */
            }

            host.Dispose();

            // Delete all keys for this queue
            var db = _redis.GetDatabase();
            var server = _redis.GetServer(_redis.GetEndPoints()[0]);
            var keys = server.Keys(pattern: $"rdq:{queueName}:*").ToArray();
            if (keys.Any()) await db.KeyDeleteAsync(keys);
        }

        return (host, queue, Cleanup);
    }

    private static DelayQueueOptions BuildOptions(string queueName) => new()
    {
        QueueName = queueName,
        ConsumerGroup = "test-group",
        ConsumerName = $"consumer-{Guid.NewGuid():N}",
        PollingInterval = TimeSpan.FromMilliseconds(300),
        ScanBatchSize = 50,
        MaxRetries = 2,
        StreamMaxLength = 1,
        RetryBaseDelay = TimeSpan.FromMilliseconds(500),
        PelClaimInterval = TimeSpan.FromSeconds(300) // disable during tests
        
    };

    // ------------------------------------------------------------------
    // Tests
    // ------------------------------------------------------------------

    [Fact]
    public async Task Enqueue_ShouldTriggerHandler_AfterDelay()
    {
        var tcs = new TaskCompletionSource<DelayMessage<TestMessage>>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        var handler = new LambdaHandler<TestMessage>(msg =>
        {
            tcs.TrySetResult(msg);
            return Task.CompletedTask;
        });

        var (_, queue, cleanup) = await BuildAndStartAsync(handler, NewQueueName());
        try
        {
            var before = DateTimeOffset.UtcNow;
            await queue.EnqueueAsync(new TestMessage("hello"), TimeSpan.FromMilliseconds(600));

            var received = await tcs.Task.WaitAsync(TimeSpan.FromSeconds(8));

            Assert.Equal("hello", received.Payload.Text);
            Assert.Equal(0, received.RetryCount);
            // Should fire no earlier than scheduled
            Assert.True(received.ExecuteAt >= before.AddMilliseconds(500),
                $"ExecuteAt {received.ExecuteAt} is too early (before {before.AddMilliseconds(500)})");
        }
        finally
        {
            await cleanup();
        }
    }

    [Fact]
    public async Task Cancel_BeforeExecution_ShouldPreventHandler()
    {
        var handlerCalled = false;
        var handler = new LambdaHandler<TestMessage>(_ =>
        {
            handlerCalled = true;
            return Task.CompletedTask;
        });

        var (_, queue, cleanup) = await BuildAndStartAsync(handler, NewQueueName());
        try
        {
            await queue.EnqueueAsync(new TestMessage("cancel-me"), TimeSpan.FromSeconds(30),
                messageId: "cancel-test-msg");

            var cancelled = await queue.CancelAsync("cancel-test-msg");
            Assert.True(cancelled, "Cancel should return true.");

            await Task.Delay(TimeSpan.FromSeconds(2));
            Assert.False(handlerCalled, "Handler must NOT be called for cancelled message.");
        }
        finally
        {
            await cleanup();
        }
    }

    [Fact]
    public async Task Cancel_NonExistentMessage_ReturnsFalse()
    {
        var handler = new LambdaHandler<TestMessage>(_ => Task.CompletedTask);
        var (_, queue, cleanup) = await BuildAndStartAsync(handler, NewQueueName());
        try
        {
            var result = await queue.CancelAsync("does-not-exist");
            Assert.False(result);
        }
        finally
        {
            await cleanup();
        }
    }

    [Fact]
    public async Task SameMessageId_ShouldUpsert_FireOnlyOnce()
    {
        var callCount = 0;
        var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handler = new LambdaHandler<TestMessage>(_ =>
        {
            if (Interlocked.Increment(ref callCount) == 1) tcs.TrySetResult();
            return Task.CompletedTask;
        });

        var (_, queue, cleanup) = await BuildAndStartAsync(handler, NewQueueName());
        try
        {
            // Same ID twice → upsert, should fire only once
            await queue.EnqueueAsync(new TestMessage("v1"), TimeSpan.FromMilliseconds(800), messageId: "upsert-id");
            await queue.EnqueueAsync(new TestMessage("v2"), TimeSpan.FromMilliseconds(800), messageId: "upsert-id");

            // Wait for it to fire
            await tcs.Task.WaitAsync(TimeSpan.FromSeconds(6));
            // Extra time to see if it fires a second time
            await Task.Delay(TimeSpan.FromSeconds(2));

            Assert.Equal(1, callCount);
        }
        finally
        {
            await cleanup();
        }
    }

    [Fact]
    public async Task FailingHandler_ShouldRetryThenMoveToDlq()
    {
        var attempts = 0;
        var handler = new LambdaHandler<TestMessage>(_ =>
        {
            Interlocked.Increment(ref attempts);
            throw new InvalidOperationException("always fail");
        });

        var (_, queue, cleanup) = await BuildAndStartAsync(handler, NewQueueName());
        try
        {
            await queue.EnqueueAsync(new TestMessage("fail"), TimeSpan.FromMilliseconds(400));

            // MaxRetries=2 → 3 attempts, waits: 400ms + 500ms + 1000ms + buffer
            await Task.Delay(TimeSpan.FromSeconds(10));

            Assert.Equal(3, attempts); // original + 2 retries
            var dlq = await queue.GetDeadLetterCountAsync();
            Assert.True(dlq >= 1, $"Expected ≥1 DLQ entry, got {dlq}");
        }
        finally
        {
            await cleanup();
        }
    }

    [Fact]
    public async Task BatchEnqueue_ShouldDeliverAllMessages()
    {
        var received = new System.Collections.Concurrent.ConcurrentBag<string>();
        var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var handler = new LambdaHandler<TestMessage>(msg =>
        {
            received.Add(msg.Payload.Text);
            if (received.Count == 3) tcs.TrySetResult();
            return Task.CompletedTask;
        });

        var (_, queue, cleanup) = await BuildAndStartAsync(handler, NewQueueName());
        try
        {
            await queue.EnqueueBatchAsync(
            [
                (new TestMessage("a"), TimeSpan.FromMilliseconds(500)),
                (new TestMessage("b"), TimeSpan.FromMilliseconds(600)),
                (new TestMessage("c"), TimeSpan.FromMilliseconds(700)),
            ]);

            await tcs.Task.WaitAsync(TimeSpan.FromSeconds(8));

            Assert.Equal(3, received.Count);
            Assert.Contains("a", received);
            Assert.Contains("b", received);
            Assert.Contains("c", received);
        }
        finally
        {
            await cleanup();
        }
    }
}

// ------------------------------------------------------------------
// Helpers
// ------------------------------------------------------------------

public record TestMessage(string Text);

internal sealed class LambdaHandler<T> : IDelayMessageHandler<T>
{
    private readonly Func<DelayMessage<T>, Task> _func;
    public LambdaHandler(Func<DelayMessage<T>, Task> func) => _func = func;
    public Task HandleAsync(DelayMessage<T> message, CancellationToken ct) => _func(message);
}