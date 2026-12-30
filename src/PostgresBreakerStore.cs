using Microsoft.Extensions.Options;
using Npgsql;
using NpgsqlTypes;

namespace Relay;

/// <summary>
/// Circuit-breaker state in Postgres, shared by every instance that uses the same table. One row per destination holds the failure count, the time the
/// circuit opened and the probe slot's expiry. The probe slot is claimed with a single conditional <c>UPDATE</c>, so exactly one instance probes at a time,
/// and a slot whose holder died is free again after <see cref="RelayOptions.LeaseDuration"/>. Time is passed in by the caller (one clock for the process),
/// so instances with skewed clocks should be kept within a few seconds of each other.
/// </summary>
public sealed class PostgresBreakerStore(NpgsqlDataSource dataSource, IOptions<RelayOptions> options, string table = PostgresBreakerStore.DefaultTable) : IBreakerStore
{
    public const string DefaultTable = "relay_breakers";

    private readonly string _table = PostgresRelayStore.Qualify(table);
    private readonly string _name = table;
    private readonly RelayOptions _o = options.Value;

    private const string CreateSql = """
        CREATE TABLE IF NOT EXISTS relay_breakers (
          destination  text        PRIMARY KEY,
          failures     integer     NOT NULL DEFAULT 0,
          opened_at    timestamptz NULL,
          probe_until  timestamptz NULL
        );
        """;

    /// <summary>The DDL of this store's table; apply it in a migration, or run <see cref="EnsureSchemaAsync"/>.</summary>
    public string SchemaSql => SchemaFor(_name);

    /// <summary>The DDL for a table (<c>table</c> or <c>schema.table</c>).</summary>
    public static string SchemaFor(string table)
        => CreateSql.Replace("CREATE TABLE IF NOT EXISTS relay_breakers (", $"CREATE TABLE IF NOT EXISTS {PostgresRelayStore.Qualify(table)} (", StringComparison.Ordinal);

    public async Task EnsureSchemaAsync(CancellationToken ct = default)
    {
        await using var cmd = dataSource.CreateCommand(SchemaSql);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task<BreakerSnapshot> SnapshotAsync(DateTimeOffset now, CancellationToken ct)
    {
        if (_o.CircuitFailureThreshold <= 0) return BreakerSnapshot.Empty;
        await using var cmd = dataSource.CreateCommand(
            $"SELECT destination, (opened_at IS NOT NULL AND (@now < opened_at + @break OR probe_until > @now)) AS blocked FROM {_table} WHERE opened_at IS NOT NULL OR failures > 0");
        cmd.Parameters.AddWithValue("now", NpgsqlDbType.TimestampTz, now);
        cmd.Parameters.AddWithValue("break", NpgsqlDbType.Interval, _o.CircuitBreakDuration);
        var blocked = new HashSet<string>();
        var tripped = new HashSet<string>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var destination = reader.GetString(0);
            tripped.Add(destination);
            if (reader.GetBoolean(1)) blocked.Add(destination);
        }
        return new BreakerSnapshot(blocked, tripped);
    }

    public async Task<bool> TryAcquireAsync(string destination, DateTimeOffset now, CancellationToken ct)
    {
        if (_o.CircuitFailureThreshold <= 0) return true;

        // Claim the probe slot if, and only if, the circuit is open, the break has elapsed and nobody holds a live slot. One statement, so two instances cannot both win.
        await using (var claim = dataSource.CreateCommand(
            $"""
            UPDATE {_table} SET probe_until = @now + @lease
            WHERE destination = @d AND opened_at IS NOT NULL AND @now >= opened_at + @break AND (probe_until IS NULL OR probe_until <= @now)
            """))
        {
            claim.Parameters.AddWithValue("d", destination);
            claim.Parameters.AddWithValue("now", NpgsqlDbType.TimestampTz, now);
            claim.Parameters.AddWithValue("break", NpgsqlDbType.Interval, _o.CircuitBreakDuration);
            claim.Parameters.AddWithValue("lease", NpgsqlDbType.Interval, _o.LeaseDuration);
            if (await claim.ExecuteNonQueryAsync(ct) == 1) return true;
        }

        // Not the probe. Admit only if the circuit is closed (no row, or never opened).
        await using var check = dataSource.CreateCommand($"SELECT opened_at IS NULL FROM {_table} WHERE destination = @d");
        check.Parameters.AddWithValue("d", destination);
        return await check.ExecuteScalarAsync(ct) is null or true;
    }

    public async Task RecordSuccessAsync(string destination, CancellationToken ct)
    {
        await using var cmd = dataSource.CreateCommand($"UPDATE {_table} SET failures = 0, opened_at = NULL, probe_until = NULL WHERE destination = @d AND (failures <> 0 OR opened_at IS NOT NULL OR probe_until IS NOT NULL)");
        cmd.Parameters.AddWithValue("d", destination);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task RecordFailureAsync(string destination, DateTimeOffset now, CancellationToken ct)
    {
        if (_o.CircuitFailureThreshold <= 0) return;
        await using var cmd = dataSource.CreateCommand(
            $"""
            INSERT INTO {_table} AS b (destination, failures, opened_at)
            VALUES (@d, 1, CASE WHEN @threshold <= 1 THEN @now END)
            ON CONFLICT (destination) DO UPDATE SET
              probe_until = NULL,
              failures    = b.failures + 1,
              opened_at   = CASE WHEN b.opened_at IS NOT NULL OR b.failures + 1 >= @threshold THEN @now END
            """);
        cmd.Parameters.AddWithValue("d", destination);
        cmd.Parameters.AddWithValue("now", NpgsqlDbType.TimestampTz, now);
        cmd.Parameters.AddWithValue("threshold", _o.CircuitFailureThreshold);
        await cmd.ExecuteNonQueryAsync(ct);
    }
}
