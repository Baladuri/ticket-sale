using System.Net;
using System.Net.Http.Json;
using System.Net.Sockets;
using System.Text.Json;
using Confluent.Kafka;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Xunit;

namespace Checkout.Tests;

// Runs Orders in-process against the real Postgres and Kafka. Each test starts and stops its own Orders.
// Classes in the same collection never run at the same time.
[Collection("checkout")]
public sealed class OrderOutboxTests
{
    private const string RealKafka = "localhost:9092";
    private const string DeadKafka = "localhost:1";

    private sealed record OrderResponse(Guid OrderId, string Status, int AmountCents);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Creating_an_order_sends_one_charge_to_Kafka()
    {
        await using var orders = StartOrders(RealKafka);
        var client = orders.CreateClient();

        var response = await CreateOrderAsync(client, Guid.NewGuid(), "succeeds", "A1", "A2");
        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        var created = await ReadOrderAsync(response);

        var saved = await client.GetFromJsonAsync<OrderResponse>($"/orders/{created.OrderId}", Ct);
        Assert.Equal(created, saved);
        Assert.Equal("PaymentPending", saved!.Status);
        Assert.Equal(10_000, saved.AmountCents); // 2 seats at 50 EUR

        var charge = Assert.Single(await ReadChargesAsync(created.OrderId));
        Assert.Equal("ChargePayment", charge.GetProperty("type").GetString());
        Assert.Equal(created.OrderId, charge.GetProperty("orderId").GetGuid());
        Assert.Equal(created.OrderId.ToString(), charge.GetProperty("idempotencyKey").GetString());
        Assert.Equal(10_000, charge.GetProperty("amountCents").GetInt32());
        Assert.Equal("succeeds", charge.GetProperty("paymentMethod").GetString());
        Assert.NotEqual(Guid.Empty, charge.GetProperty("messageId").GetGuid());
    }

    [Fact]
    public async Task If_the_message_cannot_be_saved_the_order_is_not_saved()
    {
        await using var orders = StartOrders(RealKafka);
        var client = orders.CreateClient();
        var holdId = Guid.NewGuid();

        // Makes Postgres refuse the outbox row of this one order.
        await ExecuteAsync(orders, "ALTER TABLE outbox DROP CONSTRAINT IF EXISTS test_refuse");
        await ExecuteAsync(orders, "ALTER TABLE outbox ADD CONSTRAINT test_refuse CHECK (payload NOT LIKE '%refuse-outbox%') NOT VALID");
        try
        {
            var response = await CreateOrderAsync(client, holdId, "refuse-outbox", "A1");
            Assert.Equal(HttpStatusCode.InternalServerError, response.StatusCode);
        }
        finally
        {
            await ExecuteAsync(orders, "ALTER TABLE outbox DROP CONSTRAINT test_refuse");
        }

        Assert.Equal(0L, await ScalarAsync(orders, "SELECT count(*) FROM orders WHERE hold_id = $1", holdId));
    }

    [Fact]
    public async Task An_order_created_while_Kafka_is_down_is_sent_later()
    {
        Guid orderId;
        await using (var orders = StartOrders(DeadKafka))
        {
            var response = await CreateOrderAsync(orders.CreateClient(), Guid.NewGuid(), "succeeds", "A1");
            Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
            orderId = (await ReadOrderAsync(response)).OrderId;

            await Task.Delay(TimeSpan.FromSeconds(1), Ct);
            Assert.Equal(1L, await UnsentAsync(orders, orderId));
        }

        await using var restarted = StartOrders(RealKafka);
        restarted.CreateClient();

        Assert.Single(await ReadChargesAsync(orderId));
        await WaitUntilAsync(async () => await UnsentAsync(restarted, orderId) == 0L);
    }

    [Fact]
    public async Task Ordering_the_same_hold_many_times_creates_one_order_and_one_charge()
    {
        await using var orders = StartOrders(RealKafka);
        var client = orders.CreateClient();
        var holdId = Guid.NewGuid();

        var responses = await Task.WhenAll(Enumerable.Range(0, 20)
            .Select(_ => CreateOrderAsync(client, holdId, "succeeds", "A1")));

        Assert.Equal(1, responses.Count(r => r.StatusCode == HttpStatusCode.Accepted));
        Assert.Equal(19, responses.Count(r => r.StatusCode == HttpStatusCode.OK));
        var ids = await Task.WhenAll(responses.Select(async r => (await ReadOrderAsync(r)).OrderId));
        var orderId = Assert.Single(ids.Distinct());
        Assert.Single(await ReadChargesAsync(orderId));
        Assert.Equal(1L, await ScalarAsync(orders, "SELECT count(*) FROM outbox WHERE key = $1", orderId.ToString()));
    }

    [Fact]
    public async Task Invalid_requests_are_rejected_and_an_unknown_order_is_not_found()
    {
        await using var orders = StartOrders(RealKafka);
        var client = orders.CreateClient();

        Assert.Equal(HttpStatusCode.BadRequest, (await CreateOrderAsync(client, Guid.NewGuid(), "succeeds")).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await CreateOrderAsync(client, Guid.NewGuid(), "succeeds", "A1", "A1")).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await CreateOrderAsync(client, Guid.NewGuid(), "", "A1")).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await CreateOrderAsync(client, Guid.Empty, "succeeds", "A1")).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await client.GetAsync($"/orders/{Guid.NewGuid()}", Ct)).StatusCode);
    }

    // Any public type of the Orders project tells the factory which service to start.
    private static WebApplicationFactory<Orders.DatabaseHealthCheck> StartOrders(string kafka)
    {
        AssertServicesAreStopped();
        return new WebApplicationFactory<Orders.DatabaseHealthCheck>()
            .WithWebHostBuilder(host => host.UseSetting("Kafka:BootstrapServers", kafka));
    }

    // A service started by hand shares the database and Kafka, so it would handle the tests' messages.
    private static void AssertServicesAreStopped()
    {
        foreach (var port in new[] { 5101, 5102, 5103 })
        {
            using var socket = new TcpClient();
            try
            {
                socket.Connect(IPAddress.Loopback, port);
            }
            catch (SocketException)
            {
                continue;
            }
            Assert.Fail($"Stop the services before running these tests: port {port} is in use.");
        }
    }

    private static Task<HttpResponseMessage> CreateOrderAsync(
        HttpClient client, Guid holdId, string paymentMethod, params string[] seatIds) =>
        client.PostAsJsonAsync("/orders", new { holdId, eventId = 1, seatIds, paymentMethod }, Ct);

    private static async Task<OrderResponse> ReadOrderAsync(HttpResponseMessage response) =>
        (await response.Content.ReadFromJsonAsync<OrderResponse>(Ct))!;

    private static async Task<long> UnsentAsync(WebApplicationFactory<Orders.DatabaseHealthCheck> orders, Guid orderId) =>
        (long)(await ScalarAsync(orders, "SELECT count(*) FROM outbox WHERE key = $1 AND sent_at IS NULL", orderId.ToString()))!;

    private static async Task<object?> ScalarAsync(
        WebApplicationFactory<Orders.DatabaseHealthCheck> orders, string sql, params object[] values)
    {
        await using var command = orders.Services.GetRequiredService<NpgsqlDataSource>().CreateCommand(sql);
        foreach (var value in values)
        {
            command.Parameters.Add(new NpgsqlParameter { Value = value });
        }
        return await command.ExecuteScalarAsync(Ct);
    }

    private static Task ExecuteAsync(WebApplicationFactory<Orders.DatabaseHealthCheck> orders, string sql) =>
        ScalarAsync(orders, sql);

    private static async Task WaitUntilAsync(Func<Task<bool>> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(15);
        while (!await condition())
        {
            Assert.True(DateTime.UtcNow < deadline, "Condition not met within 15 seconds.");
            await Task.Delay(100, Ct);
        }
    }

    // Reads payment.commands from the start, without joining a consumer group. After the first match it
    // keeps reading for two more seconds, to catch a message that was sent twice.
    private static Task<List<JsonElement>> ReadChargesAsync(Guid orderId) => Task.Run(() =>
    {
        using var consumer = new ConsumerBuilder<string?, string>(new ConsumerConfig
        {
            BootstrapServers = RealKafka,
            GroupId = "checkout-tests", // required by the client, never used to commit
            EnableAutoCommit = false
        }).Build();
        consumer.Assign(Enumerable.Range(0, 3)
            .Select(p => new TopicPartitionOffset("payment.commands", p, Offset.Beginning)));

        var found = new List<JsonElement>();
        var deadline = DateTime.UtcNow.AddSeconds(15);
        while (DateTime.UtcNow < deadline)
        {
            var result = consumer.Consume(TimeSpan.FromMilliseconds(200));
            if (result?.Message.Key != orderId.ToString())
            {
                continue;
            }
            found.Add(JsonDocument.Parse(result.Message.Value).RootElement);
            if (found.Count == 1)
            {
                deadline = DateTime.UtcNow.AddSeconds(2);
            }
        }
        consumer.Close();
        return found;
    }, Ct);
}
