using System.Text.Json;
using DbUp;
using Npgsql;
using NpgsqlTypes;
using TradeReconciliation.Platform;

namespace TradeReconciliation.Runtime;

public sealed record Envelope(TradeEvent? Trade, Watermark? Watermark, string RawPayload,
    string Topic, int Partition, long Offset, DateTimeOffset? PublishedAtUtc = null)
{
    public string InputId => $"{Topic}:{Partition}:{Offset}";
    public DateTimeOffset Time => Trade?.ReceivedTimeUtc ?? Watermark!.EventTimeUtc;
}

public sealed record StoredBreak(Guid Id, string Key, int Episode, string TradeRef, string Source,
    string Type, string Details, string Status, DateTimeOffset DetectedAt, DateTimeOffset? ResolvedAt);

/// <summary>SQL transactions keep the append-only event log and its projections consistent.</summary>
public sealed class Store(Settings settings) : IAsyncDisposable
{
    private readonly NpgsqlDataSource _database = NpgsqlDataSource.Create(settings.Postgres);
    public void Migrate()
    {
        using var connection = new NpgsqlConnection(settings.Postgres);
        connection.Open();
        using var migrationLock = new NpgsqlCommand("SELECT pg_advisory_lock(829316059)", connection);
        migrationLock.ExecuteNonQuery();
        try
        {
            var result = DeployChanges.To.PostgresqlDatabase(settings.Postgres)
                .WithScriptsEmbeddedInAssembly(typeof(Store).Assembly)
                .WithTransactionPerScript().JournalToPostgresqlTable("public", "reconflow_schema_versions")
                .Build().PerformUpgrade();
            if (!result.Successful) throw new InvalidOperationException("Database migration failed.", result.Error);
        }
        finally
        {
            using var release = new NpgsqlCommand("SELECT pg_advisory_unlock(829316059)", connection);
            release.ExecuteNonQuery();
        }
    }

    public async Task<bool> ApplyAsync(Envelope input, CancellationToken token)
    {
        if ((input.Trade is null) == (input.Watermark is null)) throw new FormatException("Envelope needs exactly one input.");
        input.Trade?.Validate();
        await using var connection = await _database.OpenConnectionAsync(token);
        await using var transaction = await connection.BeginTransactionAsync(token);
        await Execute(connection, transaction, "SELECT pg_advisory_xact_lock(829316060)", token);
        var events = await ReadEvents(connection, transaction, token);

        if (input.Trade is { } trade)
        {
            var duplicate = events.SingleOrDefault(x => x.Source == trade.Source && x.SourceSequence == trade.SourceSequence);
            if (duplicate is not null)
            {
                if (duplicate with { ReceivedTimeUtc = trade.ReceivedTimeUtc, RawRef = trade.RawRef } != trade)
                    throw new FormatException("Source sequence conflicts with an existing event.");
                return false;
            }

            var status = events.Any(x => x.Source == trade.Source && x.TradeRef == trade.TradeRef && x.Version > trade.Version)
                ? "STALE" : "APPLIED";
            await Execute(connection, transaction, """
                INSERT INTO reconflow.events(event_id,source,source_sequence,trade_ref,version,price,payload,status)
                VALUES($1,$2,$3,$4,$5,$6,$7,$8)
                """, token, trade.EventId, trade.Source.ToString(), trade.SourceSequence, trade.TradeRef,
                trade.Version, trade.Price, Json(trade), status);
            events.Add(trade);
        }
        else
        {
            var watermark = input.Watermark!;
            if (!Enum.IsDefined(watermark.Source) || watermark.EventTimeUtc.Offset != TimeSpan.Zero
                || watermark.EventTimeUtc.Ticks % 10 != 0)
                throw new FormatException("Invalid watermark source or UTC timestamp.");
            await Execute(connection, transaction, """
                INSERT INTO reconflow.watermarks(source,event_time) VALUES($1,$2)
                ON CONFLICT(source) DO UPDATE SET event_time=EXCLUDED.event_time
                WHERE reconflow.watermarks.event_time < EXCLUDED.event_time
                """, token, watermark.Source.ToString(), watermark.EventTimeUtc);
        }
        await Execute(connection, transaction, """
            INSERT INTO reconflow.input_log(input_id,payload,event_time) VALUES($1,$2,$3)
            ON CONFLICT(input_id) DO NOTHING
            """, token, input.InputId, Json(input), input.Time);
        await Refresh(connection, transaction, events, input.Time, token);
        await transaction.CommitAsync(token);
        return true;
    }

    public async Task RebuildAsync(CancellationToken token)
    {
        await using var connection = await _database.OpenConnectionAsync(token);
        await using var transaction = await connection.BeginTransactionAsync(token);
        await Execute(connection, transaction, "SELECT pg_advisory_xact_lock(829316060)", token);
        var events = await ReadEvents(connection, transaction, token);
        var time = events.Count == 0 ? DateTimeOffset.UnixEpoch : events.Max(x => x.ReceivedTimeUtc);
        await Refresh(connection, transaction, events, time, token);
        await transaction.CommitAsync(token);
    }

    private async Task Refresh(NpgsqlConnection connection, NpgsqlTransaction transaction,
        List<TradeEvent> events, DateTimeOffset time, CancellationToken token)
    {
        var watermarks = new List<Watermark>();
        await using (var command = new NpgsqlCommand("SELECT source,event_time FROM reconflow.watermarks", connection, transaction))
        await using (var rows = await command.ExecuteReaderAsync(token))
            while (await rows.ReadAsync(token))
                watermarks.Add(new(Enum.Parse<Feed>(rows.GetString(0)), rows.GetFieldValue<DateTimeOffset>(1)));
        var issues = Projection.Issues(events, watermarks, settings.Rules);
        var stored = await ReadBreaks(connection, transaction, token);
        foreach (var opened in stored.Where(x => x.Status is "Open" or "Acknowledged"))
        {
            if (issues.Any(x => x.Key == opened.Key)) continue;
            await Execute(connection, transaction, """
                UPDATE reconflow.breaks SET status='AutoResolved',resolved_at=GREATEST(detected_at,$2)
                WHERE break_id=$1
                """, token, opened.Id, time);
        }
        foreach (var issue in issues)
        {
            if (stored.Any(x => x.Key == issue.Key && x.Status is "Open" or "Acknowledged")) continue;
            var episode = stored.Where(x => x.Key == issue.Key).Select(x => x.Episode).DefaultIfEmpty().Max() + 1;
            var id = TradeEvent.Id(FormattableString.Invariant($"{issue.Key}:{episode}"));
            await Execute(connection, transaction, """
                INSERT INTO reconflow.breaks(break_id,issue_key,episode,trade_ref,source,type,details,status,detected_at)
                VALUES($1,$2,$3,$4,$5,$6,$7,'Open',$8)
                """, token, id, issue.Key, episode, issue.TradeRef, issue.Broker.ToString(), issue.Type, issue.Details, time);
        }
        await Execute(connection, transaction, "DELETE FROM reconflow.positions", token);
        foreach (var position in Projection.Positions(events))
            await Execute(connection, transaction, """
                INSERT INTO reconflow.positions(account,symbol,currency,payload) VALUES($1,$2,$3,$4)
                """, token, position.Account, position.Symbol, position.Currency, Json(position));
    }

    private static async Task<List<TradeEvent>> ReadEvents(NpgsqlConnection connection,
        NpgsqlTransaction? transaction, CancellationToken token)
    {
        var result = new List<TradeEvent>();
        await using var command = new NpgsqlCommand("SELECT payload::text FROM reconflow.events ORDER BY ordinal", connection, transaction);
        await using var rows = await command.ExecuteReaderAsync(token);
        while (await rows.ReadAsync(token)) result.Add(JsonSerializer.Deserialize<TradeEvent>(rows.GetString(0))!);
        return result;
    }

    public async Task<IReadOnlyList<TradeEvent>> EventsAsync(CancellationToken token)
    {
        await using var connection = await _database.OpenConnectionAsync(token);
        return await ReadEvents(connection, null, token);
    }

    public async Task<IReadOnlyList<StoredBreak>> BreaksAsync(CancellationToken token)
    {
        await using var connection = await _database.OpenConnectionAsync(token);
        return await ReadBreaks(connection, null, token);
    }

    private static async Task<List<StoredBreak>> ReadBreaks(NpgsqlConnection connection,
        NpgsqlTransaction? transaction, CancellationToken token)
    {
        var result = new List<StoredBreak>();
        await using var command = new NpgsqlCommand("""
            SELECT break_id,issue_key,episode,trade_ref,source,type,details,status,detected_at,resolved_at
            FROM reconflow.breaks ORDER BY detected_at,break_id
            """, connection, transaction);
        await using var rows = await command.ExecuteReaderAsync(token);
        while (await rows.ReadAsync(token))
            result.Add(new(rows.GetGuid(0), rows.GetString(1), rows.GetInt32(2), rows.GetString(3), rows.GetString(4),
                rows.GetString(5), rows.GetString(6), rows.GetString(7), rows.GetFieldValue<DateTimeOffset>(8),
                rows.IsDBNull(9) ? null : rows.GetFieldValue<DateTimeOffset>(9)));
        return result;
    }

    public async Task<bool> AcknowledgeAsync(Guid id, string note, CancellationToken token)
    {
        if (string.IsNullOrWhiteSpace(note)) throw new FormatException("Acknowledgment needs a note.");
        await using var connection = await _database.OpenConnectionAsync(token);
        await using var transaction = await connection.BeginTransactionAsync(token);
        await Execute(connection, transaction, "SELECT pg_advisory_xact_lock(829316060)", token);
        var changed = await Execute(connection, transaction,
            "UPDATE reconflow.breaks SET status='Acknowledged' WHERE break_id=$1 AND status='Open'", token, id);
        if (changed == 0) return false;
        await Execute(connection, transaction, """
            INSERT INTO reconflow.acknowledgments(break_id,note,acknowledged_at) VALUES($1,$2,$3)
            ON CONFLICT(break_id) DO NOTHING
            """, token, id, note, DateTimeOffset.UtcNow);
        await transaction.CommitAsync(token);
        return true;
    }

    private static NpgsqlParameter Json<T>(T value) => new() { NpgsqlDbType = NpgsqlDbType.Jsonb, Value = JsonSerializer.Serialize(value) };

    private static async Task<int> Execute(NpgsqlConnection connection, NpgsqlTransaction transaction,
        string sql, CancellationToken token, params object[] values)
    {
        await using var command = new NpgsqlCommand(sql, connection, transaction);
        foreach (var value in values) command.Parameters.Add(value is NpgsqlParameter p ? p : new() { Value = value });
        return await command.ExecuteNonQueryAsync(token);
    }

    public async Task RecordLatencyAsync(Envelope input, CancellationToken token)
    {
        if (input.PublishedAtUtc is not { } published) return;
        // Wall-clock measurements are for observability; reconciliation uses event-time watermarks.
        var milliseconds = Math.Max(0, (DateTimeOffset.UtcNow - published).TotalMilliseconds);
        await using var connection = await _database.OpenConnectionAsync(token);
        await using var command = new NpgsqlCommand("""
            INSERT INTO reconflow.latency_samples(input_id,milliseconds) VALUES($1,$2)
            ON CONFLICT(input_id) DO NOTHING
            """, connection)
        {
            Parameters = { new() { Value = input.InputId }, new() { Value = milliseconds } }
        };
        await command.ExecuteNonQueryAsync(token);
    }

    public async Task<double[]> LatenciesAsync(CancellationToken token)
    {
        var result = new List<double>();
        await using var connection = await _database.OpenConnectionAsync(token);
        await using var command = new NpgsqlCommand(
            "SELECT milliseconds FROM reconflow.latency_samples ORDER BY recorded_at DESC LIMIT 10000", connection);
        await using var reader = await command.ExecuteReaderAsync(token);
        while (await reader.ReadAsync(token)) result.Add(reader.GetDouble(0));
        return result.ToArray();
    }

    public ValueTask DisposeAsync() => _database.DisposeAsync();
}
