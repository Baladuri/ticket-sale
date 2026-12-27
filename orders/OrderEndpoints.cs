using Npgsql;

namespace Orders;

public sealed record CreateOrderRequest(Guid HoldId, int EventId, string[]? SeatIds, string? PaymentMethod);

public sealed record OrderResponse(Guid OrderId, string Status, int AmountCents);

public static class OrderEndpoints
{
    private const int SeatPriceCents = 5000;
    private const string Currency = "EUR";

    public static void MapOrderEndpoints(this WebApplication app)
    {
        app.MapPost("/orders", async (CreateOrderRequest request, NpgsqlDataSource dataSource, CancellationToken ct) =>
        {
            var seatIds = request.SeatIds;
            if (request.HoldId == Guid.Empty || string.IsNullOrWhiteSpace(request.PaymentMethod)
                || seatIds is null || seatIds.Length == 0 || seatIds.Any(string.IsNullOrWhiteSpace)
                || seatIds.Distinct().Count() != seatIds.Length)
            {
                return Results.BadRequest(new { error = "holdId, paymentMethod and a list of seatIds without duplicates are required." });
            }

            var (order, isNew) = await CreateAsync(dataSource, request.HoldId, request.EventId, seatIds, request.PaymentMethod, ct);
            return isNew ? Results.Accepted($"/orders/{order.OrderId}", order) : Results.Ok(order);
        });

        app.MapGet("/orders/{orderId:guid}", async (Guid orderId, NpgsqlDataSource dataSource, CancellationToken ct) =>
        {
            await using var command = dataSource.CreateCommand(
                "SELECT order_id, status, amount_cents FROM orders WHERE order_id = $1");
            command.Parameters.Add(new() { Value = orderId });
            var order = await ReadOrderAsync(command, ct);
            return order is null ? Results.NotFound() : Results.Ok(order);
        });
    }

    // Saves the order and its charge message in one transaction: both exist, or neither.
    private static async Task<(OrderResponse Order, bool IsNew)> CreateAsync(
        NpgsqlDataSource dataSource, Guid holdId, int eventId, string[] seatIds, string paymentMethod, CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        await using var transaction = await connection.BeginTransactionAsync(ct);

        await using var insert = new NpgsqlCommand("""
            INSERT INTO orders (order_id, hold_id, event_id, seat_ids, payment_method, amount_cents, status)
            VALUES ($1, $2, $3, $4, $5, $6, 'PaymentPending')
            ON CONFLICT (hold_id) DO NOTHING
            RETURNING order_id, status, amount_cents
            """, connection, transaction)
        {
            Parameters =
            {
                new() { Value = Guid.NewGuid() },
                new() { Value = holdId },
                new() { Value = eventId },
                new() { Value = seatIds },
                new() { Value = paymentMethod },
                new() { Value = seatIds.Length * SeatPriceCents }
            }
        };
        var order = await ReadOrderAsync(insert, ct);

        if (order is null)
        {
            // This hold was already ordered, for example by a double click.
            await using var select = new NpgsqlCommand(
                "SELECT order_id, status, amount_cents FROM orders WHERE hold_id = $1", connection, transaction)
            {
                Parameters = { new() { Value = holdId } }
            };
            return ((await ReadOrderAsync(select, ct))!, false);
        }

        var charge = new ChargePayment(
            Guid.NewGuid(), order.OrderId, order.OrderId.ToString(), order.AmountCents, Currency, paymentMethod);
        await Outbox.AddAsync(transaction, "payment.commands", order.OrderId, charge, ct);

        await transaction.CommitAsync(ct);
        return (order, true);
    }

    private static async Task<OrderResponse?> ReadOrderAsync(NpgsqlCommand command, CancellationToken ct)
    {
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await reader.ReadAsync(ct)
            ? new OrderResponse(reader.GetGuid(0), reader.GetString(1), reader.GetInt32(2))
            : null;
    }
}
