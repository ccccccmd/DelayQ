using System.Collections.Concurrent;
using System.Text.Json;
using System.Text.Json.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace DelayQ.Tests;

public sealed class EnvelopeTests : RedisTest
{
    // A newer producer has added fields to both the envelope and the DTO.
    private const string Original = """
        {"messageId":"key","payload":{"number":42,"currency":"CNY","nested":[1,2]},"futureField":true,
        "enqueuedAt":"2025-01-01T00:00:00Z","executeAt":"2025-01-01T00:00:00Z","retryCount":0}
        """;

    private sealed record Order(int Number);

    private sealed class OrderConverter : JsonConverter<Order>
    {
        public override Order Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
        {
            using var doc = JsonDocument.ParseValue(ref reader);
            var number = doc.RootElement.GetProperty("number").GetInt32();
            return number <= 0 ? throw new ArgumentException("Invalid order") : new Order(number);
        }

        public override void Write(Utf8JsonWriter writer, Order value, JsonSerializerOptions options)
            => throw new NotSupportedException("This worker only reads payloads.");
    }

    private sealed class OrderHandler(ConcurrentQueue<int> seen) : IDelayMessageHandler<Order>
    {
        public Task HandleAsync(DelayMessage<Order> message, CancellationToken ct)
        {
            seen.Enqueue(message.Payload.Number);
            if (message.Payload.Number == 42) throw new InvalidOperationException();
            return Task.CompletedTask;
        }
    }

    private IHost OrderHost(ConcurrentQueue<int> seen) => HostWith(s =>
    {
        s.AddSingleton(seen);
        s.AddDelayQueue<Order, OrderHandler>(o =>
        {
            Configure(o);
            o.MaxConcurrency = 1;
            o.MaxRetries = 1;
            o.JsonOptions.Converters.Add(new OrderConverter());
        });
    });

    private async Task SeedAsync(string id, int number)
    {
        var json = Original.Replace("key", id).Replace("42", number.ToString());
        await Db.HashSetAsync(Keys.PayloadsHash, id, json);
        await Db.SortedSetAddAsync(Keys.DelayZSet, id, 0);
    }

    [RedisFact]
    public async Task ThrowingConverter_IsolatesOneMessageAndKeepsItsOriginalDeadLetter()
    {
        var seen = new ConcurrentQueue<int>();
        var host = OrderHost(seen);
        var admin = host.Services.GetRequiredService<IDelayQueueAdmin<Order>>();
        await SeedAsync("a", 0);
        await SeedAsync("b", 1);
        await host.StartAsync();
        var stopping = host.Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping;
        await UntilAsync(async () => stopping.IsCancellationRequested || await Db.HashLengthAsync(Keys.PayloadsHash) == 0);
        Assert.False(stopping.IsCancellationRequested);
        Assert.Equal([1], seen.ToArray());
        var dead = Assert.Single(await admin.GetDeadLettersAsync());
        Assert.Equal("deserialization_error", dead.Reason);
        Assert.Equal(Original.Replace("key", "a").Replace("42", "0"), dead.PayloadJson);
        Assert.False(await admin.ReplayAsync(dead.EntryId));
        Assert.Equal(dead, Assert.Single(await admin.GetDeadLettersAsync()));
    }

    [RedisFact]
    public async Task RetryAndReplay_KeepUnknownFieldsWithoutCallingThePayloadWriter()
    {
        var seen = new ConcurrentQueue<int>();
        var host = OrderHost(seen);
        var admin = host.Services.GetRequiredService<IDelayQueueAdmin<Order>>();
        await SeedAsync("key", 42);
        await host.StartAsync();
        var stopping = host.Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping;
        await UntilAsync(async () => stopping.IsCancellationRequested || await Db.StreamLengthAsync(Keys.DeadLetterStream) == 1);
        Assert.False(stopping.IsCancellationRequested);
        Assert.Equal([42, 42], seen.ToArray());
        var dead = Assert.Single(await admin.GetDeadLettersAsync());
        CheckPayload(dead.PayloadJson, 1);
        Assert.True(await admin.ReplayAsync(dead.EntryId, TimeSpan.FromHours(1)));
        var replay = (await Db.HashGetAsync(Keys.PayloadsHash, "key")).ToString();
        CheckPayload(replay, 0);
        Assert.Contains("deliveryId", replay);

        static void CheckPayload(string json, int retries)
        {
            using var document = JsonDocument.Parse(json);
            var root = document.RootElement;
            Assert.Equal(retries, root.GetProperty("retryCount").GetInt32());
            Assert.True(root.GetProperty("futureField").GetBoolean());
            Assert.Equal("""{"number":42,"currency":"CNY","nested":[1,2]}""", root.GetProperty("payload").GetRawText());
        }
    }

    [RedisFact]
    public async Task InvalidRetryCount_IsRejectedByBothConsumerAndReplay()
    {
        var host = OrderHost(new ConcurrentQueue<int>());
        var admin = host.Services.GetRequiredService<IDelayQueueAdmin<Order>>();
        var invalid = Original.Replace("\"retryCount\":0", "\"retryCount\":-1");
        await Db.HashSetAsync(Keys.PayloadsHash, "key", invalid);
        await Db.SortedSetAddAsync(Keys.DelayZSet, "key", 0);
        await host.StartAsync();
        await UntilAsync(async () => await Db.StreamLengthAsync(Keys.DeadLetterStream) == 1);
        var dead = Assert.Single(await admin.GetDeadLettersAsync());
        Assert.Equal("deserialization_error", dead.Reason);
        Assert.False(await admin.ReplayAsync(dead.EntryId));
        Assert.Equal(dead, Assert.Single(await admin.GetDeadLettersAsync()));
    }

    [RedisFact]
    public async Task IgnoreDefaultValues_StillWritesRequiredFieldsAndRetriesWithCustomNaming()
    {
        var seen = new ConcurrentQueue<int>();
        var host = HostWith(s =>
        {
            s.AddSingleton(seen);
            s.AddDelayQueue<int, ZeroHandler>(o =>
            {
                Configure(o);
                o.JsonOptions.DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingDefault;
                o.JsonOptions.PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower;
            });
        });
        var queue = host.Services.GetRequiredService<IDelayQueue<int>>();
        await queue.EnqueueAsync(0, DateTimeOffset.MinValue, "zero");
        await host.StartAsync();
        await UntilAsync(async () => !await Db.HashExistsAsync(Keys.PayloadsHash, "zero"));
        Assert.Equal([0, 1], seen.ToArray());
        Assert.Equal(0, await queue.GetDeadLetterCountAsync());
    }

    private sealed class ZeroHandler(ConcurrentQueue<int> seen) : IDelayMessageHandler<int>
    {
        public Task HandleAsync(DelayMessage<int> message, CancellationToken ct)
        {
            if (message.Payload == 0) seen.Enqueue(message.RetryCount);
            if (message.RetryCount == 0) throw new InvalidOperationException();
            return Task.CompletedTask;
        }
    }
}
