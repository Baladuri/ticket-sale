using System.Data;
using Npgsql;

namespace Reservation;

public sealed record Hold(Guid HoldId, DateTimeOffset ExpiresAt);

public sealed class SeatHolds(NpgsqlDataSource dataSource)
{
    /// <summary>
    /// Holds all the given seats for 5 minutes under one new hold id.
    /// Returns null if they cannot all be held. The caller has already rejected empty lists and duplicates.
    /// Guarantees:
    ///  - a seat never has two live holds, however many calls run at once;
    ///  - all requested seats are held, or none of them; an unknown seat fails the whole call;
    ///  - "5 minutes" and "expired" are judged by the database clock; an expired hold can be taken over;
    ///  - losing a race returns null, never an exception, and overlapping calls do not deadlock.
    /// </summary>
    public async Task<Hold?> HoldAsync(int eventId, IReadOnlyList<string> seatIds, CancellationToken ct)
    {
        var holdId = Guid.NewGuid();

        await using var connection = await dataSource.OpenConnectionAsync(ct);
        // Read Committed: after waiting for a row lock, Postgres re-checks the WHERE clause on the new row.
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, ct);

        // Lock the free seats in seat order (so overlapping requests cannot deadlock), then hold them.
        await using var command = new NpgsqlCommand("""
            WITH free AS (
                SELECT event_id, seat_id FROM seats
                WHERE event_id = $1 AND seat_id = ANY($2)
                  AND (held_until IS NULL OR held_until <= now())
                ORDER BY seat_id
                FOR UPDATE
            )
            UPDATE seats AS s
            SET hold_id = $3, held_until = now() + interval '5 minutes'
            FROM free
            WHERE s.event_id = free.event_id AND s.seat_id = free.seat_id
            RETURNING s.held_until
            """, connection, transaction)
        {
            Parameters =
            {
                new() { Value = eventId },
                new() { Value = seatIds.ToArray() },
                new() { Value = holdId }
            }
        };

        var held = 0;
        var expiresAt = default(DateTimeOffset);
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                expiresAt = reader.GetFieldValue<DateTimeOffset>(0);
                held++;
            }
        }

        if (held != seatIds.Count)
        {
            return null; // disposing the uncommitted transaction rolls back: all or nothing
        }

        await transaction.CommitAsync(ct);
        return new Hold(holdId, expiresAt);
    }

    /// <summary>
    /// Releases a live hold. Returns false if there is no live hold with this id (unknown, released or expired).
    /// Guarantees:
    ///  - only seats that still belong to this hold are freed, never ones someone else has taken since.
    /// </summary>
    public async Task<bool> ReleaseAsync(Guid holdId, CancellationToken ct)
    {
        // Matching on hold_id means seats re-held by someone else are never touched. Same lock order as above.
        await using var command = dataSource.CreateCommand("""
            WITH mine AS (
                SELECT event_id, seat_id FROM seats
                WHERE hold_id = $1 AND held_until > now()
                ORDER BY seat_id
                FOR UPDATE
            )
            UPDATE seats AS s
            SET hold_id = NULL, held_until = NULL
            FROM mine
            WHERE s.event_id = mine.event_id AND s.seat_id = mine.seat_id
            """);
        command.Parameters.Add(new() { Value = holdId });

        return await command.ExecuteNonQueryAsync(ct) > 0;
    }
}
