namespace DelayQ;

/// <summary>Optional queue inspection and recovery operations. Protect access to raw payloads.</summary>
public interface IDelayQueueAdmin<T>
{
    /// <summary>Reads a point-in-time approximation. Individual Redis reads may observe concurrent changes.</summary>
    Task<DelayQueueStatistics> GetStatisticsAsync(CancellationToken ct = default);

    /// <summary>Returns entries oldest first. Pass the last entry ID as the exclusive cursor.</summary>
    Task<IReadOnlyList<DeadLetterEntry>> GetDeadLettersAsync(
        int count = 50, string? afterId = null, CancellationToken ct = default);

    /// <summary>Starts a new delivery. Returns false for missing, invalid or conflicting messages.</summary>
    Task<bool> ReplayAsync(string entryId, TimeSpan delay = default, CancellationToken ct = default);

    Task<bool> DeleteDeadLetterAsync(string entryId, CancellationToken ct = default);
}

public sealed record DelayQueueStatistics(
    long ScheduledCount,
    long ReadyCount,
    long PendingCount,
    long DeadLetterCount,
    long OverdueCount,
    TimeSpan? ScheduleLag,
    TimeSpan? OldestPendingEntryAge);

public sealed record DeadLetterEntry(
    string EntryId,
    string MessageId,
    string PayloadJson,
    string Reason,
    DateTimeOffset? FailedAt,
    string? SourceEntryId);
