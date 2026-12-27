using System.Net;
using System.Net.Http.Json;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Xunit;

namespace Reservation.Tests;

// Runs the service in-process against the real Postgres (docker compose up -d).
// Every test uses its own event id and resets it, so tests do not affect each other or the seed data.
public sealed class SeatHoldTests(WebApplicationFactory<Program> factory) : IClassFixture<WebApplicationFactory<Program>>
{
    private sealed record HoldResponse(Guid HoldId, DateTimeOffset ExpiresAt);
    private sealed record SeatResponse(string SeatId, string Status);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Thousand_parallel_requests_for_ten_seats_give_exactly_ten_holds()
    {
        const int eventId = 9001;
        var client = await ResetEventAsync(eventId, seatCount: 10);

        var responses = await RunTogetherAsync(1000, i => HoldAsync(client, eventId, $"S{i % 10 + 1}"));

        AssertStatusCounts(responses, created: 10, conflict: 990);
        var holdIds = await Task.WhenAll(responses.Where(r => r.StatusCode == HttpStatusCode.Created)
            .Select(async r => (await ReadHoldAsync(r)).HoldId));
        Assert.Equal(10, holdIds.Distinct().Count());
        Assert.Equal(10, (await HeldSeatsAsync(client, eventId)).Count);
    }

    [Fact]
    public async Task Hold_expires_five_minutes_from_now()
    {
        const int eventId = 9002;
        var client = await ResetEventAsync(eventId, seatCount: 1);

        var hold = await ReadHoldAsync(await HoldAsync(client, eventId, "S1"));

        // The database clock decides; the margin allows for drift between it and this machine.
        Assert.InRange(hold.ExpiresAt - DateTimeOffset.UtcNow, TimeSpan.FromMinutes(4), TimeSpan.FromMinutes(6));
    }

    [Fact]
    public async Task A_request_including_a_taken_seat_holds_nothing()
    {
        const int eventId = 9003;
        var client = await ResetEventAsync(eventId, seatCount: 3);
        await ReadHoldAsync(await HoldAsync(client, eventId, "S2"));

        var response = await HoldAsync(client, eventId, "S1", "S2", "S3");

        Assert.Equal(HttpStatusCode.Conflict, response.StatusCode);
        Assert.Equal(["S2"], await HeldSeatsAsync(client, eventId));
    }

    [Fact]
    public async Task A_request_including_an_unknown_seat_holds_nothing()
    {
        const int eventId = 9004;
        var client = await ResetEventAsync(eventId, seatCount: 1);

        var response = await HoldAsync(client, eventId, "S1", "NOPE");

        Assert.Equal(HttpStatusCode.Conflict, response.StatusCode);
        Assert.Empty(await HeldSeatsAsync(client, eventId));
    }

    [Fact]
    public async Task An_expired_hold_counts_as_available_and_can_be_taken()
    {
        const int eventId = 9005;
        var client = await ResetEventAsync(eventId, seatCount: 1);
        var old = await ReadHoldAsync(await HoldAsync(client, eventId, "S1"));
        await ExpireAsync(old.HoldId);

        Assert.Empty(await HeldSeatsAsync(client, eventId));
        var taken = await ReadHoldAsync(await HoldAsync(client, eventId, "S1"));
        Assert.NotEqual(old.HoldId, taken.HoldId);
    }

    [Fact]
    public async Task Releasing_a_hold_frees_the_seat_once()
    {
        const int eventId = 9006;
        var client = await ResetEventAsync(eventId, seatCount: 1);
        var hold = await ReadHoldAsync(await HoldAsync(client, eventId, "S1"));

        var first = await client.DeleteAsync($"/holds/{hold.HoldId}", Ct);
        var second = await client.DeleteAsync($"/holds/{hold.HoldId}", Ct);

        Assert.Equal(HttpStatusCode.NoContent, first.StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, second.StatusCode);
        Assert.Empty(await HeldSeatsAsync(client, eventId));
    }

    [Fact]
    public async Task Releasing_an_expired_hold_does_not_touch_the_new_holder()
    {
        const int eventId = 9007;
        var client = await ResetEventAsync(eventId, seatCount: 1);
        var old = await ReadHoldAsync(await HoldAsync(client, eventId, "S1"));
        await ExpireAsync(old.HoldId);
        var current = await ReadHoldAsync(await HoldAsync(client, eventId, "S1"));

        var response = await client.DeleteAsync($"/holds/{old.HoldId}", Ct);

        Assert.Equal(HttpStatusCode.NotFound, response.StatusCode);
        Assert.Equal(["S1"], await HeldSeatsAsync(client, eventId));
        // The new hold is still the one on the seat: it can be released.
        var release = await client.DeleteAsync($"/holds/{current.HoldId}", Ct);
        Assert.Equal(HttpStatusCode.NoContent, release.StatusCode);
    }

    [Fact]
    public async Task Overlapping_multi_seat_requests_never_share_a_seat()
    {
        const int eventId = 9008;
        var client = await ResetEventAsync(eventId, seatCount: 10);

        // Three neighbouring seats per request, half of them listed in reverse order to provoke deadlocks.
        var responses = await RunTogetherAsync(200, i =>
        {
            var seats = Enumerable.Range(0, 3).Select(k => $"S{(i + k) % 10 + 1}");
            return HoldAsync(client, eventId, (i % 2 == 0 ? seats : seats.Reverse()).ToArray());
        });

        Assert.All(responses, r => Assert.Contains(r.StatusCode, new[] { HttpStatusCode.Created, HttpStatusCode.Conflict }));
        var winners = responses.Count(r => r.StatusCode == HttpStatusCode.Created);
        Assert.InRange(winners, 1, 3);
        // If two holds shared a seat, fewer than winners * 3 seats would be held.
        Assert.Equal(winners * 3, (await HeldSeatsAsync(client, eventId)).Count);
    }

    private async Task<HttpClient> ResetEventAsync(int eventId, int seatCount)
    {
        var client = factory.CreateClient(); // starts the service, which creates the table
        await ExecuteAsync("DELETE FROM seats WHERE event_id = $1", eventId);
        await ExecuteAsync("INSERT INTO seats (event_id, seat_id) SELECT $1, 'S' || n FROM generate_series(1, $2) AS n",
            eventId, seatCount);
        return client;
    }

    // Test setup only: pretends the 5 minutes have passed.
    private Task ExpireAsync(Guid holdId) =>
        ExecuteAsync("UPDATE seats SET held_until = now() - interval '1 second' WHERE hold_id = $1", holdId);

    private async Task ExecuteAsync(string sql, params object[] values)
    {
        await using var command = factory.Services.GetRequiredService<NpgsqlDataSource>().CreateCommand(sql);
        foreach (var value in values)
        {
            command.Parameters.Add(new NpgsqlParameter { Value = value });
        }
        await command.ExecuteNonQueryAsync(Ct);
    }

    private static Task<HttpResponseMessage> HoldAsync(HttpClient client, int eventId, params string[] seatIds) =>
        client.PostAsJsonAsync($"/events/{eventId}/holds", new { seatIds }, Ct);

    private static async Task<HoldResponse> ReadHoldAsync(HttpResponseMessage response)
    {
        Assert.Equal(HttpStatusCode.Created, response.StatusCode);
        return (await response.Content.ReadFromJsonAsync<HoldResponse>(Ct))!;
    }

    private static async Task<List<string>> HeldSeatsAsync(HttpClient client, int eventId)
    {
        var seats = await client.GetFromJsonAsync<SeatResponse[]>($"/events/{eventId}/seats", Ct);
        return seats!.Where(s => s.Status == "held").Select(s => s.SeatId).ToList();
    }

    // Creates all the tasks first, then lets them go at the same moment.
    private static async Task<T[]> RunTogetherAsync<T>(int count, Func<int, Task<T>> action)
    {
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var tasks = Enumerable.Range(0, count).Select(async i =>
        {
            await gate.Task;
            return await action(i);
        }).ToArray();
        gate.SetResult();
        return await Task.WhenAll(tasks);
    }

    private static void AssertStatusCounts(HttpResponseMessage[] responses, int created, int conflict)
    {
        var actual = string.Join(", ", responses.GroupBy(r => (int)r.StatusCode).OrderBy(g => g.Key)
            .Select(g => $"{g.Key} x{g.Count()}"));
        var expected = $"201 x{created}, 409 x{conflict}";
        Assert.Equal(expected, actual);
    }
}
