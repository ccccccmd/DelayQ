using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using DelayQ.Internal;
using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using Xunit;

namespace DelayQ.Tests;

public sealed class ConfigurationTests
{
    [Fact]
    public void IgnoringDefaults_DoesNotRemoveRequiredEnvelopeFields()
    {
        var options = new JsonSerializerOptions(JsonSerializerDefaults.Web)
        {
            DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingDefault,
            PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower
        };
        var json = JsonSerializer.SerializeToUtf8Bytes(new MessageEnvelope<int>
        {
            MessageId = "id", Payload = 0, EnqueuedAt = default, ExecuteAt = default
        }, options);
        var message = MessageEnvelope<int>.Read("id", json, options);
        Assert.Equal(0, message.Payload);
        var retry = MessageEnvelope<int>.Reschedule(json, options, DateTimeOffset.UnixEpoch, 1);
        var updated = MessageEnvelope<int>.Read("id", retry, options);
        Assert.Equal(1, updated.RetryCount);
        Assert.Equal(DateTimeOffset.UnixEpoch, updated.ExecuteAt);
        Assert.Equal(0, updated.Payload);
        Assert.Null(updated.DeliveryId);
    }

    [Fact]
    public void Rescheduling_UsesActualJsonContractAfterCustomResolverRenames()
    {
        var resolver = new DefaultJsonTypeInfoResolver();
        resolver.Modifiers.Add(info =>
        {
            foreach (var property in info.Properties) property.Name = "x_" + property.Name;
        });
        var options = new JsonSerializerOptions(JsonSerializerDefaults.Web) { TypeInfoResolver = resolver };
        var json = JsonSerializer.SerializeToUtf8Bytes(new MessageEnvelope<string>
        {
            MessageId = "key", DeliveryId = "old", Payload = "hello",
            EnqueuedAt = DateTimeOffset.UnixEpoch, ExecuteAt = DateTimeOffset.UnixEpoch
        }, options);
        var next = DateTimeOffset.UnixEpoch.AddHours(2);
        var retry = MessageEnvelope<string>.Reschedule(json, options, next, 1);
        var message = MessageEnvelope<string>.Read("key", retry, options);
        Assert.Equal(1, message.RetryCount);
        Assert.Equal(next, message.ExecuteAt);
        Assert.Equal("old", message.DeliveryId);
        var replay = MessageEnvelope<string>.Reschedule(retry, options, next, 0, next);
        var fresh = MessageEnvelope<string>.Read("key", replay, options);
        Assert.Equal(0, fresh.RetryCount);
        Assert.NotEqual("old", fresh.DeliveryId);
        Assert.Equal(next, fresh.EnqueuedAt);
    }

    [Fact]
    public void Rescheduling_PreservesPropertySpecificConvertersAndNumberHandling()
    {
        foreach (var useConverter in new[] { true, false })
        {
            var resolver = new DefaultJsonTypeInfoResolver();
            resolver.Modifiers.Add(info =>
            {
                if (info.Type != typeof(MessageEnvelope<int>)) return;
                var retry = info.Properties.Single(p => p.Name == "retryCount");
                if (useConverter) retry.CustomConverter = new TaggedIntegerConverter();
                else retry.NumberHandling = JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString;
            });
            var options = new JsonSerializerOptions(JsonSerializerDefaults.Web) { TypeInfoResolver = resolver };
            var json = JsonSerializer.SerializeToUtf8Bytes(new MessageEnvelope<int>
            {
                MessageId = "key", Payload = 65, EnqueuedAt = default, ExecuteAt = default
            }, options);
            var next = DateTimeOffset.UnixEpoch;
            var retry = MessageEnvelope<int>.Reschedule(json, options, next, 2);
            var replay = MessageEnvelope<int>.Reschedule(retry, options, next, 0, next);
            foreach (var (bytes, expected) in new[] { (retry, 2), (replay, 0) })
            {
                using var doc = JsonDocument.Parse(bytes);
                Assert.Equal(useConverter ? $"r{expected}" : expected.ToString(),
                    doc.RootElement.GetProperty("retryCount").GetString());
                Assert.Equal(65, doc.RootElement.GetProperty("payload").GetInt32());
                Assert.Equal(expected, MessageEnvelope<int>.Read("key", bytes, options).RetryCount);
            }
        }
    }

    private sealed class TaggedIntegerConverter : JsonConverter<int>
    {
        public override int Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
            => int.Parse(reader.GetString()!.AsSpan(1));
        public override void Write(Utf8JsonWriter writer, int value, JsonSerializerOptions options)
            => writer.WriteStringValue($"r{value}");
    }

    [Fact]
    public void RetryAndReplay_KeepRawPayloadAndUseTheConfiguredPropertyNames()
    {
        var options = new JsonSerializerOptions(JsonSerializerDefaults.Web);
        var json = """
            {"MessageId":"m","DeliveryId":"d","Payload":{"a":[1.00, 2],"b":"x"},"EXTRA":42,
            "EnqueuedAt":"2025-01-02T03:00:00Z","ExecuteAt":"2025-01-02T04:00:00Z","RETRYCOUNT":1}
            """u8.ToArray();
        var executeAt = DateTimeOffset.UnixEpoch.AddDays(3);
        var retry = MessageEnvelope<JsonElement>.Reschedule(json, options, executeAt, 2);
        var updated = MessageEnvelope<JsonElement>.Read("m", retry, options);
        Assert.Equal("d", updated.DeliveryId);
        Assert.Equal(2, updated.RetryCount);
        Assert.Equal(executeAt, updated.ExecuteAt);
        const string payload = """{"a":[1.00, 2],"b":"x"}""";
        Assert.Equal(payload, updated.Payload.GetRawText());
        var replay = MessageEnvelope<JsonElement>.Reschedule(retry, options, executeAt, 0, DateTimeOffset.UnixEpoch);
        var fresh = MessageEnvelope<JsonElement>.Read("m", replay, options);
        Assert.Equal(0, fresh.RetryCount);
        Assert.NotNull(fresh.DeliveryId);
        Assert.NotEqual("d", fresh.DeliveryId);
        Assert.Equal(DateTimeOffset.UnixEpoch, fresh.EnqueuedAt);
        Assert.Equal(payload, fresh.Payload.GetRawText());
        using var doc = JsonDocument.Parse(replay);
        Assert.Equal(42, doc.RootElement.GetProperty("EXTRA").GetInt32());
        Assert.False(doc.RootElement.TryGetProperty("RETRYCOUNT", out _));
    }

    [Fact]
    public void OnlyKnownTemporaryRedisFailuresAreRetried()
    {
        foreach (var code in new[] { "LOADING", "BUSY", "MASTERDOWN", "NOREPLICAS", "READONLY", "TRYAGAIN", "CLUSTERDOWN" })
            Assert.True(DelayQueueService<string>.IsTransient(new RedisServerException(code + " server busy")));
        foreach (var code in new[] { "BUSYGROUP", "WRONGTYPE", "NOPERM", "DELAYQ_GROUP", "ERR" })
            Assert.False(DelayQueueService<string>.IsTransient(new RedisServerException(code + " invalid command")));
    }

    [Fact]
    public void Score_NeverRoundsADeadlineBackwards()
    {
        var when = DateTimeOffset.FromUnixTimeMilliseconds(10000).ToOffset(TimeSpan.FromHours(8));
        Assert.Equal(10000, MessageEnvelope<string>.Score(when));
        Assert.Equal(10001, MessageEnvelope<string>.Score(when.AddTicks(1)));
        Assert.Equal(10000, MessageEnvelope<string>.Score(when.AddTicks(-1)));
    }

    [Fact]
    public void RejectInvalidSettingsDuringRegistration()
    {
        Action<DelayQueueOptions>[] invalid =
        [
            o => o.QueueName = " ",
            o => o.ConsumerGroup = "",
            o => o.ConsumerName = "",
            o => o.KeyPrefix = "",
            o => o.ScanBatchSize = -1,
            o => o.ConsumeBatchSize = 0,
            o => o.EnqueueBatchSize = 0,
            o => o.MaxBatchPayloadBytes = 0,
            o => o.MaxConcurrency = 0,
            o => o.MaxRetries = -1,
            o => o.PollingInterval = TimeSpan.Zero,
            o => o.ConsumePollingInterval = TimeSpan.FromTicks(1),
            o => o.PelClaimInterval = TimeSpan.MaxValue,
            o => o.PelClaimAfter = TimeSpan.Zero,
            o => o.RetryBaseDelay = TimeSpan.FromMilliseconds(-1),
            o => o.RetryMaxDelay = TimeSpan.MinValue,
            o => o.JsonOptions = null!,
            o => o.TimeProvider = null!
        ];
        foreach (var configure in invalid)
        {
            var services = new ServiceCollection();
            Assert.ThrowsAny<ArgumentException>(() => services.AddDelayQueueProducer<string>(configure));
            Assert.Empty(services);
        }
    }

    [Fact]
    public void RejectDuplicateKeysAndAmbiguousNames()
    {
        var services = new ServiceCollection();
        services.AddDelayQueueProducer<string>(o => o.QueueName = "orders");
        Assert.Throws<InvalidOperationException>(() =>
            services.AddDelayQueueProducer<int>(o => o.QueueName = "orders"));
        Assert.Throws<InvalidOperationException>(() => services.AddDelayQueueProducer<string>(o =>
        {
            o.KeyPrefix = "separate";
            o.QueueName = "orders";
        }));
    }

    [Fact]
    public void ExistingKeysStayUnchanged_AndClusterHashTagsAreOptIn()
    {
        var options = new DelayQueueOptions { QueueName = "orders" };
        Assert.Equal("rdq:orders:ready", new RedisKeyHelper(options).ReadyStream.ToString());
        options.QueueName = "{legacy}";
        Assert.Equal("rdq:{legacy}:ready", new RedisKeyHelper(options.Snapshot()).ReadyStream.ToString());
        options.UseClusterHashTag = true;
        Assert.Throws<ArgumentException>(() => options.Snapshot());
        options.QueueName = "orders";
        Assert.Equal("rdq:{orders}:ready", new RedisKeyHelper(options.Snapshot()).ReadyStream.ToString());
    }

    [Fact]
    public void Backoff_IsBoundedEvenForVeryLargeRetryCounts()
    {
        var options = new DelayQueueOptions { QueueName = "orders", MaxRetries = 5000, RetryMaxDelay = TimeSpan.FromSeconds(15) };
        var error = new InvalidOperationException();
        Assert.Equal(TimeSpan.FromSeconds(5), options.RetryDelay(1, error));
        Assert.Equal(TimeSpan.FromSeconds(10), options.RetryDelay(2, error));
        Assert.Equal(TimeSpan.FromSeconds(15), options.RetryDelay(5000, error));
        Assert.Null(options.RetryDelay(5001, error));
        options.UseRetryJitter = true;
        Assert.InRange(options.RetryDelay(3, error)!.Value.TotalSeconds, 7.49, 15);
        options.RetryDelayProvider = (_, _) => null;
        Assert.Null(options.RetryDelay(1, error));
    }

    [Fact]
    public async Task HandlerFactory_IsHonoredAndOwnedByOneScopedRegistration()
    {
        var created = 0;
        var disposed = 0;
        var services = new ServiceCollection();
        services.AddScoped(_ =>
        {
            created++;
            return new DisposableHandler(() => disposed++);
        });
        services.AddDelayQueue<string, DisposableHandler>(o => o.QueueName = "test");
        await using var provider = services.BuildServiceProvider(validateScopes: true);
        await using (var scope = provider.CreateAsyncScope())
        {
            var sp = scope.ServiceProvider;
            var instance = sp.GetRequiredService<DisposableHandler>();
            var normal = sp.GetRequiredService<IDelayMessageHandler<string>>();
            var named = sp.GetRequiredKeyedService<IDelayMessageHandler<string>>("test");
            Assert.Same(normal, named);
            await named.HandleAsync(new DelayMessage<string>
            {
                MessageId = "one",
                Payload = "text",
                EnqueuedAt = DateTimeOffset.UtcNow,
                ExecuteAt = DateTimeOffset.UtcNow
            }, default);
            Assert.Equal(1, instance.Calls);
        }
        Assert.Equal(1, created);
        Assert.Equal(1, disposed);
    }

    private sealed class DisposableHandler(Action dispose) : IDelayMessageHandler<string>, IDisposable
    {
        public int Calls { get; private set; }
        public void Dispose() => dispose();
        public Task HandleAsync(DelayMessage<string> message, CancellationToken ct)
        {
            Calls++;
            return Task.CompletedTask;
        }
    }
}
