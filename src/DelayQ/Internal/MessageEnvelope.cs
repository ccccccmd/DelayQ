using System.Buffers;
using System.Diagnostics;
using System.Reflection;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;

namespace DelayQ.Internal;

/// <summary>
/// Internal envelope stored in the payloads hash. Carries routing metadata alongside the payload.
/// </summary>
internal sealed class MessageEnvelope<T>
{
    [JsonIgnore(Condition = JsonIgnoreCondition.Never)]
    public required string MessageId { get; init; }
    public string? DeliveryId { get; init; }
    public string? TraceParent { get; init; }
    [JsonIgnore(Condition = JsonIgnoreCondition.Never)]
    public required T Payload { get; init; }
    [JsonIgnore(Condition = JsonIgnoreCondition.Never)]
    public required DateTimeOffset EnqueuedAt { get; init; }
    [JsonIgnore(Condition = JsonIgnoreCondition.Never)]
    public required DateTimeOffset ExecuteAt { get; init; }
    public int RetryCount { get; init; }

    public static MessageEnvelope<T> Read(string id, ReadOnlySpan<byte> json, JsonSerializerOptions options)
    {
        var envelope = JsonSerializer.Deserialize<MessageEnvelope<T>>(json, options);
        if (envelope is null || string.IsNullOrWhiteSpace(id) || envelope.MessageId != id || envelope.RetryCount < 0)
            throw new JsonException("Invalid DelayQ envelope or mismatched message ID.");
        return envelope;
    }

    // Only change scheduling metadata. A handler may mutate its DTO, an older reader may
    // ignore new fields, and a converter that reads a payload need not support writing it.
    public static byte[] Reschedule(byte[] json, JsonSerializerOptions options, DateTimeOffset executeAt,
        int retryCount, DateTimeOffset? replayedAt = null)
    {
        // A TypeInfoResolver may rename properties after the naming policy has run.
        // Guessing a second name would keep the previous retry count alive indefinitely.
        options.MakeReadOnly(populateMissingResolver: true);
        var contract = options.GetTypeInfo(typeof(MessageEnvelope<T>));
        JsonPropertyInfo Property(string member)
        {
            var property = contract.Properties.FirstOrDefault(p => p.AttributeProvider is MemberInfo info && info.Name == member);
            if (property?.Get is null || property.Set is null)
                throw new JsonException($"Missing DelayQ metadata property '{member}'.");
            return property;
        }
        var attempt = Property(nameof(RetryCount));
        var deadline = Property(nameof(ExecuteAt));
        var replaced = new HashSet<string>(options.PropertyNameCaseInsensitive
            ? StringComparer.OrdinalIgnoreCase : StringComparer.Ordinal)
        {
            attempt.Name, deadline.Name
        };
        if (replayedAt.HasValue)
            replaced.UnionWith([Property(nameof(EnqueuedAt)).Name, Property(nameof(DeliveryId)).Name, Property(nameof(TraceParent)).Name]);

        var buffer = new ArrayBufferWriter<byte>(json.Length);
        using var writer = new Utf8JsonWriter(buffer, new JsonWriterOptions { Encoder = options.Encoder });
        writer.WriteStartObject();
        CopyOriginalFields(json, options, replaced, writer);
        void Write<TValue>(JsonPropertyInfo property, TValue value)
        {
            // Root-value serialization does not inherit a member's converter or number handling.
            var settings = options;
            var numbers = property.NumberHandling ?? contract.NumberHandling;
            if (property.CustomConverter is not null || numbers.HasValue)
            {
                settings = new JsonSerializerOptions(options);
                if (numbers.HasValue) settings.NumberHandling = numbers.Value;
                if (property.CustomConverter is { } converter) settings.Converters.Insert(0, converter);
            }
            writer.WritePropertyName(property.Name);
            JsonSerializer.Serialize(writer, value, settings);
        }
        Write(attempt, retryCount);
        Write(deadline, executeAt.ToUniversalTime());
        if (replayedAt is { } now)
        {
            Write(Property(nameof(EnqueuedAt)), now);
            Write(Property(nameof(DeliveryId)), Guid.NewGuid().ToString("N"));
            if (Activity.Current?.Id is { } parent) Write(Property(nameof(TraceParent)), parent);
        }
        writer.WriteEndObject();
        writer.Flush();
        return buffer.WrittenSpan.ToArray();
    }

    private static void CopyOriginalFields(ReadOnlySpan<byte> json, JsonSerializerOptions options,
        HashSet<string> replaced, Utf8JsonWriter writer)
    {
        // Skip validates the full value. Copy its UTF-8 slice without converting a large payload to a string.
        var reader = new Utf8JsonReader(json, new JsonReaderOptions
        {
            AllowTrailingCommas = options.AllowTrailingCommas,
            CommentHandling = options.ReadCommentHandling,
            MaxDepth = options.MaxDepth
        });
        if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject) throw new JsonException();
        while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
        {
            var name = reader.GetString()!;
            if (!reader.Read()) throw new JsonException();
            var start = (int)reader.TokenStartIndex;
            reader.Skip();
            if (replaced.Contains(name)) continue;
            writer.WritePropertyName(name);
            writer.WriteRawValue(json[start..(int)reader.BytesConsumed], skipInputValidation: true);
        }
        if (reader.TokenType != JsonTokenType.EndObject || reader.Read()) throw new JsonException();
    }

    // The scanner compares whole Unix milliseconds. Round up to avoid dispatch before a fractional deadline.
    public static long Score(DateTimeOffset timestamp) =>
        timestamp.ToUnixTimeMilliseconds() + (timestamp.Ticks % TimeSpan.TicksPerMillisecond == 0 ? 0 : 1);
}
