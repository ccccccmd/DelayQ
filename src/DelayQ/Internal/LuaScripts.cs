using StackExchange.Redis;

namespace DelayQ.Internal;

/// <summary>Keys use RedisKey parameters. The batch script uses positional triples for variable-size input.</summary>
internal static class LuaScripts
{
    // Redis 7+ can reject insufficient permissions before a script performs any writes.
    // Earlier servers must grant the full command set when the queue is provisioned.
    private const string Permissions = """
        local function requireCommand(command, ...)
            if redis.acl_check_cmd and not redis.acl_check_cmd(command, ...) then
                error('DELAYQ_PERMISSION Missing permission for ' .. command)
            end
        end
        """;

    // Redis scripts are isolated, but an error doesn't roll back earlier commands.
    // Check the sorted set before touching the hash, and retain the previous value on a failed ZADD.
    public const string Enqueue = Permissions + "\n" + """
        local delay, payloads = KEYS[1], KEYS[2]
        redis.call('ZCARD', delay)
        requireCommand('ZADD', delay, ARGV[2], ARGV[1])
        for i = 1, #ARGV, 3 do
            local id, score, json = ARGV[i], ARGV[i+1], ARGV[i+2]
            local previous = redis.call('HGET', payloads, id)
            redis.call('HSET', payloads, id, json)
            local added = redis.pcall('ZADD', delay, score, id)
            if type(added) == 'table' and added.err then
                if previous then redis.call('HSET', payloads, id, previous)
                else redis.call('HDEL', payloads, id) end
                return added
            end
        end
        return #ARGV / 3
        """;

    public static readonly LuaScript Cancel = LuaScript.Prepare(Permissions + "\n" + """
        redis.call('HEXISTS', @payloadsKey, @id)
        requireCommand('HDEL', @payloadsKey, @id)
        if redis.call('ZREM', @delayKey, @id) == 0 then return 0 end
        redis.call('HDEL', @payloadsKey, @id)
        return 1
        """);

    // A physical queue has one group because all replicas share the retry schedule and payload hash.
    private const string CheckGroup = """
        local groups = {}
        if redis.call('EXISTS', @readyKey) == 1 then
            groups = redis.call('XINFO', 'GROUPS', @readyKey)
        end
        if #groups > 1 or (#groups == 1 and groups[1][2] ~= @group) then
            return redis.error_reply('DELAYQ_GROUP A different consumer group is using this queue')
        end
        """;

    // Count every ready or pending version, even after a newer version replaces the payload hash.
    // The entry -> message mapping lets recovery release exactly one version after an external XDEL.
    private const string CountInFlight = """
        local function countFor(id)
            local raw = redis.call('HGET', @inFlightKey, 'n:' .. id)
            if not raw then return 0 end
            local n = tonumber(raw)
            if not n or n < 1 or n ~= math.floor(n) then error('DELAYQ_INDEX Invalid in-flight count') end
            return n
        end
        """;

    private const string TrackLegacy = """
        -- A pre-upgrade entry may already be ready or pending. Index it once on first use,
        -- without marking it as the newest delivery of that ID.
        local function trackLegacy(entry, fields)
            if redis.call('HEXISTS', @inFlightKey, entry) == 1 then return end
            for i = 1, #fields, 2 do
                if fields[i] == 'msgId' then
                    local id = fields[i+1]
                    redis.call('HSET', @inFlightKey, entry, id, 'n:' .. id, countFor(id) + 1)
                    return
                end
            end
        end
        """;

    private const string ReleaseEntry = """
        local function lookup(entry)
            local id = redis.call('HGET', @inFlightKey, entry)
            if not id then return nil, 0 end
            local n = countFor(id)
            if n == 0 then error('DELAYQ_INDEX Missing in-flight count') end
            requireCommand('HDEL', @inFlightKey, entry)
            if n > 1 then requireCommand('HSET', @inFlightKey, 'n:' .. id, n - 1) end
            return id, n
        end
        local function release(entry, id, n)
            if not id then return end
            local field = 'n:' .. id
            if n == 1 then
                redis.call('HDEL', @inFlightKey, field, 'last:' .. id, entry)
            else
                redis.call('HSET', @inFlightKey, field, n - 1)
                redis.call('HDEL', @inFlightKey, entry)
            end
        end
        """;

    private const string Track = CountInFlight + "\n" + TrackLegacy;
    private const string Release = Permissions + "\n" + CountInFlight + "\n" + ReleaseEntry;

    public static readonly LuaScript MoveDue = LuaScript.Prepare(Permissions + "\n" + CountInFlight + "\n" + """
        local ids = redis.call('ZRANGEBYSCORE', @delayKey, '-inf', @nowMs, 'LIMIT', 0, @batchSize)
        if #ids > 0 then
        """ + "\n" + CheckGroup + "\n" + """
            requireCommand('ZREM', @delayKey, ids[1])
            requireCommand('HSET', @inFlightKey, 'n:' .. ids[1], 1)
        end
        local moved, missing, bytes = 0, 0, 0
        for _, id in ipairs(ids) do
            local json = redis.call('HGET', @payloadsKey, id)
            if json then
                bytes = bytes + #json
                if moved > 0 and bytes > tonumber(@maxBytes) then break end
                local field = 'n:' .. id
                local count = countFor(id) + 1
                local entry = redis.call('XADD', @readyKey, '*', 'msgId', id, 'payload', json)
                local tracked = redis.pcall('HSET', @inFlightKey, entry, id, field, count, 'last:' .. id, entry)
                if type(tracked) == 'table' and tracked.err then
                    redis.call('XDEL', @readyKey, entry)
                    return tracked
                end
            else
                redis.call('XADD', @dlqKey, '*', 'msgId', id, 'payload', '',
                    'reason', 'missing_payload', 'failedAt', @now)
                missing = missing + 1
            end
            redis.call('ZREM', @delayKey, id)
            moved = moved + 1
        end
        local nextItem = redis.call('ZRANGE', @delayKey, 0, 0, 'WITHSCORES')
        return {moved, missing, nextItem[2]}
        """);

    public static readonly LuaScript EnsureGroup = LuaScript.Prepare(CheckGroup + "\n" + """
        if #groups == 0 then
            redis.call('XGROUP', 'CREATE', @readyKey, @group, '0-0', 'MKSTREAM')
        end
        return 1
        """);

    // Redis 5/6 and groups without lag data. Keep bodies on the server and bound each scan.
    public static readonly LuaScript CountUnread = LuaScript.Prepare("""
        local upper = @upper
        if upper == '+' then
            local last = redis.call('XREVRANGE', @readyKey, '+', '-', 'COUNT', 1)
            if #last == 0 then return {0} end
            upper = last[1][1]
        end
        local cursor, count, bytes = @cursor, 0, 0
        for i = 1, 16 do
            local page = redis.call('XRANGE', @readyKey, cursor, upper, 'COUNT', 9)
            if #page == 0 then return {count} end
            for _, entry in ipairs(page) do
                if entry[1] ~= cursor then
                    count = count + 1
                    for _, field in ipairs(entry[2]) do bytes = bytes + #field end
                end
            end
            cursor = page[#page][1]
            if #page < 9 or cursor == upper then return {count} end
            if bytes >= tonumber(@maxBytes) then break end
        end
        return {count, cursor, upper}
        """);

    // The owner and delivery count fence off late completions, including A -> B -> A transfers.
    private const string CheckOwner = """
        if #groups == 0 then return 0 end
        local p = redis.call('XPENDING', @readyKey, @group, @entryId, @entryId, 1)
        if #p == 0 or p[1][2] ~= @consumer or p[1][4] ~= tonumber(@deliveryCount) then
            return 0
        end
        """;

    // Redis 5 requires XREADGROUP outside Lua. Hand off a bounded batch from the reader
    // to the handler only after checking each entry's current owner and delivery number.
    public static readonly LuaScript AcceptRead = LuaScript.Prepare(CheckGroup + "\n" + Permissions + "\n" + Track + "\n" + """
        if #groups == 0 then return {} end
        requireCommand('XACK', @readyKey, @group, '0-0')
        requireCommand('XDEL', @readyKey, '0-0')
        requireCommand('HDEL', @payloadsKey, 'id')
        requireCommand('HDEL', @inFlightKey, 'id')
        local accepted = {}
        -- Only Redis-generated Stream IDs (milliseconds-sequence) occur in this list.
        for entry in string.gmatch(@ids, '[^,]+') do
            local p = redis.call('XPENDING', @readyKey, @group, entry, entry, 1)
            if #p > 0 and p[1][2] == @reader and p[1][4] == 1 then
                local source = redis.call('XRANGE', @readyKey, entry, entry)
                if #source > 0 then
                    trackLegacy(entry, source[1][2])
                    accepted[#accepted+1] = entry
                end
            end
        end
        if #accepted == 0 then return {} end
        accepted[#accepted+1] = 'JUSTID'
        return redis.call('XCLAIM', @readyKey, @group, @consumer, 0, unpack(accepted))
        """);

    public static readonly LuaScript Renew = LuaScript.Prepare(CheckGroup + "\n" + CheckOwner + "\n" + """
        if #redis.call('XRANGE', @readyKey, @entryId, @entryId) == 0 then return 0 end
        local renewed = redis.call('XCLAIM', @readyKey, @group, @consumer, 0, @entryId, 'JUSTID')
        return #renewed
        """);

    // Claiming and reading the delivery count must observe the same transfer of ownership.
    public static readonly LuaScript Claim = LuaScript.Prepare(CheckGroup + "\n" + Release + "\n" + TrackLegacy + "\n" + """
        if #groups == 0 then return {} end
        local before = redis.call('XPENDING', @readyKey, @group, @entryId, @entryId, 1)
        if #before == 0 or before[1][3] < tonumber(@minIdle) then return {} end
        -- Redis 7+ removes a missing entry from the PEL on XCLAIM, even with JUSTID.
        -- Preserve the recovery handle until the dead letter has actually been written.
        local entries = redis.call('XRANGE', @readyKey, @entryId, @entryId)
        if #entries == 0 then
            local id, n = lookup(@entryId)
            local original = nil
            if id and redis.call('HGET', @inFlightKey, 'last:' .. id) == @entryId
                and not redis.call('ZSCORE', @delayKey, id) then
                original = redis.call('HGET', @payloadsKey, id)
            end
            requireCommand('XACK', @readyKey, @group, @entryId)
            if original then requireCommand('HDEL', @payloadsKey, id) end
            redis.call('XADD', @dlqKey, '*', 'msgId', id or '', 'payload', original or '', 'sourceId', @entryId,
                'reason', 'missing_stream_entry', 'failedAt', @now)
            redis.call('XACK', @readyKey, @group, @entryId)
            if original then redis.call('HDEL', @payloadsKey, id) end
            release(@entryId, id, n)
            return {0}
        end
        requireCommand('XACK', @readyKey, @group, @entryId)
        requireCommand('XDEL', @readyKey, @entryId)
        requireCommand('HDEL', @payloadsKey, 'id')
        requireCommand('HDEL', @inFlightKey, @entryId)
        trackLegacy(@entryId, entries[1][2])
        local claimed = redis.call('XCLAIM', @readyKey, @group, @consumer, @minIdle, @entryId)
        if #claimed == 0 then return {} end
        local p = redis.call('XPENDING', @readyKey, @group, @entryId, @entryId, 1)
        return {p[1][4], entries[1][2]}
        """);

    // Keep the hash while in flight: its exact serialized envelope is the current generation.
    // A later enqueue, even one already completed or cancelled, must never be overwritten.
    public static readonly LuaScript Finish = LuaScript.Prepare(CheckGroup + "\n" + CheckOwner + "\n" + Release + "\n" + """
        local tracked, n = lookup(@entryId)
        if tracked and tracked ~= @id then return 0 end
        local original = @original
        if @outcome == 'success' and original == '' then
            -- Stream entries are immutable. Compare the exact stored bytes without sending
            -- the entire payload back from a successful handler. A trimmed entry stays pending.
            local source = redis.call('XRANGE', @readyKey, @entryId, @entryId)
            if #source == 0 then return 0 end
            local fields = source[1][2]
            for i = 1, #fields, 2 do
                if fields[i] == 'payload' then original = fields[i+1]; break end
            end
            if original == '' then return 0 end
        end
        local current = @id ~= '' and redis.call('HGET', @payloadsKey, @id) == original
            and not redis.call('ZSCORE', @delayKey, @id)
        requireCommand('XACK', @readyKey, @group, @entryId)
        requireCommand('XDEL', @readyKey, @entryId)
        if current and @outcome ~= 'retry' then requireCommand('HDEL', @payloadsKey, @id) end
        local status = 1
        if @outcome == 'retry' and current then
            redis.call('HSET', @payloadsKey, @id, @updated)
            local added = redis.pcall('ZADD', @delayKey, @score, @id)
            if type(added) == 'table' and added.err then
                redis.call('HSET', @payloadsKey, @id, @original)
                return added
            end
            status = 2
        elseif @outcome ~= 'success' then
            local reason = @reason
            if not current and @outcome ~= 'invalid' then reason = 'superseded' end
            redis.call('XADD', @dlqKey, '*', 'msgId', @id, 'payload', @original,
                'reason', reason, 'failedAt', @now, 'sourceId', @entryId)
            status = 3
        end
        redis.call('XACK', @readyKey, @group, @entryId)
        if current and status ~= 2 then redis.call('HDEL', @payloadsKey, @id) end
        redis.call('XDEL', @readyKey, @entryId)
        release(@entryId, tracked, n)
        return status
        """);

    public static readonly LuaScript Replay = LuaScript.Prepare(Permissions + "\n" + """
        local entries = redis.call('XRANGE', @dlqKey, @entryId, @entryId, 'COUNT', 1)
        if #entries == 0 then return 0 end
        local fields = entries[1][2]
        local id, original
        for i = 1, #fields, 2 do
            if fields[i] == 'msgId' then id = fields[i+1] end
            if fields[i] == 'payload' then original = fields[i+1] end
        end
        if id ~= @id or original ~= @original then return 0 end
        if redis.call('ZSCORE', @delayKey, id) or redis.call('HEXISTS', @payloadsKey, id) == 1
            or redis.call('HEXISTS', @inFlightKey, 'n:' .. id) == 1 then return 0 end
        requireCommand('XDEL', @dlqKey, @entryId)
        requireCommand('ZADD', @delayKey, @score, id)
        redis.call('HSET', @payloadsKey, id, @updated)
        local added = redis.pcall('ZADD', @delayKey, @score, id)
        if type(added) == 'table' and added.err then
            redis.call('HDEL', @payloadsKey, id)
            return added
        end
        local deleted = redis.pcall('XDEL', @dlqKey, @entryId)
        if deleted ~= 1 then
            redis.call('ZREM', @delayKey, id)
            redis.call('HDEL', @payloadsKey, id)
        end
        return deleted
        """);
}
