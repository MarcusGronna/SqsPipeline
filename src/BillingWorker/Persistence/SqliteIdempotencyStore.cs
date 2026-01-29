using System.Text.Json;
using Microsoft.Data.Sqlite;
using Shared;

namespace BillingWorker.Persistence;

public sealed class SqliteIdempotencyStore : IIdempotencyStore
{
    private readonly string _cs;

    public SqliteIdempotencyStore(SqliteOptions options)
    {
        _cs = options.ConnectionString;
    }

    public async Task EnsureCreatedAsync(CancellationToken ct)
    {
        await using var conn = new SqliteConnection(_cs);
        await conn.OpenAsync(ct);

        // WAL improves concurrent reads/writes a bit 
        await using (var pragma = conn.CreateCommand())
        {
            pragma.CommandText = "PRAGMA journal_mode=WAL;";
            await pragma.ExecuteNonQueryAsync();
        }

        await using var cmd = conn.CreateCommand();
        cmd.CommandText = @"
        CREATE TABLE IF NOT EXISTS idempotency (
            idempotency_key     TEXT PRIMARY KEY,
            status              INTEGER NOT NULL, -- 0=Processing, 1=Completed
            locked_until_utc    TEXT NOT NULL,
            created_at_utc      TEXT NOT NULL,
            completed_at_utc    TEXT NULL,
            last_error          TEXT NULL,
            event_json          TEXT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_idempotency_status ON idempotency(status);
        ";
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task MarkCompletedAsync(string idempotencyKey, ChargeSessionCompleted evt, CancellationToken ct)
    {
        var now = DateTimeOffset.UtcNow;
        var json = JsonSerializer.Serialize(evt);

        await using var conn = new SqliteConnection(_cs);
        await conn.OpenAsync(ct);

        await using var cmd = conn.CreateCommand();
        cmd.CommandText = @"
        UPDATE idempotency
        SET status = 1,
            completed_at_utc = $completedAt,
            locked_until_utc = $completedAt,
            last_error = NULL,
            event_json = $json
        WHERE idempotency_key = $key;";
        cmd.Parameters.AddWithValue("$completedAt", now.ToString("O"));
        cmd.Parameters.AddWithValue("$json", json);
        cmd.Parameters.AddWithValue("$key", idempotencyKey);

        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task ReleaseAsync(string idempotencyKey, Exception ex, CancellationToken ct)
    {
        var now = DateTimeOffset.UtcNow;

        await using var conn = new SqliteConnection(_cs);
        await conn.OpenAsync(ct);

        await using var cmd = conn.CreateCommand();
        cmd.CommandText = @"
        UPDATE idempotency
        SET locked_until_utc = $now,
            last_error = $err
        WHERE idempotency_key = $key
            AND status = 0;";
        cmd.Parameters.AddWithValue("$now", now.ToString("O"));
        cmd.Parameters.AddWithValue("$err", ex.Message);
        cmd.Parameters.AddWithValue("$key", idempotencyKey);

        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task<IdempotencyAcquireResult> TryAcquireAsync(
        string idempotencyKey,
        TimeSpan leaseDuration,
        CancellationToken ct)
    {
        var now = DateTimeOffset.UtcNow;
        var lockedUntil = now.Add(leaseDuration);

        await using var conn = new SqliteConnection(_cs);
        await conn.OpenAsync();

        await using var tx = await conn.BeginTransactionAsync(ct);

        // 1) Try insert (fast path)
        try
        {
            await using var insert = conn.CreateCommand();
            insert.Transaction = (SqliteTransaction?)tx;
            insert.CommandText = @"
            INSERT INTO idempotency (idempotency_key, status, locked_until_utc, created_at_utc)
            VALUES ($key, 0, $lockedUntil, $createdAt);";
            insert.Parameters.AddWithValue("$key", idempotencyKey);
            insert.Parameters.AddWithValue("$lockedUntil", lockedUntil.ToString("O"));
            insert.Parameters.AddWithValue("$createdAt", now.ToString("O"));

            await insert.ExecuteNonQueryAsync(ct);
            await tx.CommitAsync(ct);

            return IdempotencyAcquireResult.Acquired;
        }
        catch (SqliteException ex) when (ex.SqliteErrorCode == 19) // SQLITE_CONSTRAINT
        {
            // continue to read/update logic
        }

        // 2) Row exists: check status and lease 
        int status;
        DateTimeOffset currentLockedUntil;

        await using (var read = conn.CreateCommand())
        {
            read.Transaction = (SqliteTransaction?)tx;
            read.CommandText = @"
            SELECT status, locked_until_utc
            FROM idempotency
            WHERE idempotency_key = $key;";
            read.Parameters.AddWithValue("$key", idempotencyKey);

            await using var reader = await read.ExecuteReaderAsync(ct);
            if (!await reader.ReadAsync(ct))
            {
                // Extremely unlikely: insert failed but row not found
                await tx.CommitAsync();
                return IdempotencyAcquireResult.NotAcquired;
            }

            status = reader.GetInt32(0);
            currentLockedUntil = DateTimeOffset.Parse(reader.GetString(1));
        }

        if (status == 1)
        {
            await tx.CommitAsync(ct);
            return IdempotencyAcquireResult.AlreadyCompleted;
        }

        // status == 0 (Processing)
        if (currentLockedUntil > now)
        {
            // Lease still valid
            await tx.CommitAsync(ct);
            return IdempotencyAcquireResult.NotAcquired;
        }

        // Lease expired -> try to take over
        await using (var update = conn.CreateCommand())
        {
            update.Transaction = (SqliteTransaction?)tx;
            update.CommandText = @"
            UPDATE idempotency
            SET locked_until_utc = $newLockedUntil,
                last_error = NULL
            WHERE idempotency_key = $key
                AND status = 0
                AND locked_until_utc <= $now;";
            update.Parameters.AddWithValue("$newLockedUntil", lockedUntil.ToString("O"));
            update.Parameters.AddWithValue("$now", now.ToString("O"));
            update.Parameters.AddWithValue("$key", idempotencyKey);

            var rows = await update.ExecuteNonQueryAsync();
            await tx.CommitAsync(ct);

            return rows == 1 ? IdempotencyAcquireResult.Acquired : IdempotencyAcquireResult.NotAcquired;
        }
    }
}
