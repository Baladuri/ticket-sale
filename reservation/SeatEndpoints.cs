using Npgsql;

namespace Reservation;

public sealed record HoldRequest(string[]? SeatIds);

public sealed record Seat(string SeatId, string Status);

public static class SeatEndpoints
{
    public static void MapSeatEndpoints(this WebApplication app)
    {
        app.MapGet("/events/{eventId:int}/seats", async (int eventId, NpgsqlDataSource dataSource, CancellationToken ct) =>
        {
            await using var command = dataSource.CreateCommand(
                "SELECT seat_id, COALESCE(held_until > now(), false) FROM seats WHERE event_id = $1 ORDER BY seat_id");
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = eventId });

            var seats = new List<Seat>();
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                seats.Add(new Seat(reader.GetString(0), reader.GetBoolean(1) ? "held" : "available"));
            }
            return seats;
        });

        app.MapPost("/events/{eventId:int}/holds", async (int eventId, HoldRequest request, SeatHolds holds, CancellationToken ct) =>
        {
            var seatIds = request.SeatIds;
            if (seatIds is null || seatIds.Length == 0 || seatIds.Any(string.IsNullOrWhiteSpace)
                || seatIds.Distinct().Count() != seatIds.Length)
            {
                return Results.BadRequest(new { error = "seatIds must be a non-empty list without duplicates." });
            }

            var hold = await holds.HoldAsync(eventId, seatIds, ct);
            return hold is null
                ? Results.Conflict(new { error = "Not all seats are available." })
                : Results.Json(hold, statusCode: StatusCodes.Status201Created);
        });

        app.MapDelete("/holds/{holdId:guid}", async (Guid holdId, SeatHolds holds, CancellationToken ct) =>
            await holds.ReleaseAsync(holdId, ct) ? Results.NoContent() : Results.NotFound());
    }
}
