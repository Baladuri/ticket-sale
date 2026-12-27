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
    public Task<Hold?> HoldAsync(int eventId, IReadOnlyList<string> seatIds, CancellationToken ct)
    {
        throw new NotImplementedException();
    }

    /// <summary>
    /// Releases a live hold. Returns false if there is no live hold with this id (unknown, released or expired).
    /// Guarantees:
    ///  - only seats that still belong to this hold are freed, never ones someone else has taken since.
    /// </summary>
    public Task<bool> ReleaseAsync(Guid holdId, CancellationToken ct)
    {
        throw new NotImplementedException();
    }
}
