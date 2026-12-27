using System.Text.Json;
using Confluent.Kafka;
using Npgsql;

namespace Orders;

public static class Outbox
{
    /// <summary>Saves a message inside the caller's transaction. OutboxPublisher sends it after the commit.</summary>
    public static async Task AddAsync<T>(NpgsqlTransaction transaction, string topic, Guid orderId, T message, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "INSERT INTO outbox (topic, key, payload) VALUES ($1, $2, $3)", transaction.Connection, transaction)
        {
            Parameters =
            {
                new() { Value = topic },
                new() { Value = orderId.ToString() }, // same key, same partition: messages of one order stay in order
                new() { Value = JsonSerializer.Serialize(message, JsonSerializerOptions.Web) }
            }
        };
        await command.ExecuteNonQueryAsync(ct);
    }
}

/// <summary>
/// Sends saved messages to Kafka, oldest first. A crash between sending and marking as sent
/// means a message is sent again, so receivers must ignore message ids they have already handled.
/// </summary>
public sealed class OutboxPublisher(
    NpgsqlDataSource dataSource, IProducer<string, string> producer, ILogger<OutboxPublisher> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    if (await SendNextAsync(stoppingToken))
                    {
                        continue;
                    }
                    await Task.Delay(TimeSpan.FromMilliseconds(200), stoppingToken);
                }
                catch (Exception ex) when (ex is KafkaException or NpgsqlException)
                {
                    logger.LogWarning("Outbox message not sent, trying again: {Reason}", ex.Message);
                    await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken);
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Normal shutdown.
        }
    }

    private async Task<bool> SendNextAsync(CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        await using var transaction = await connection.BeginTransactionAsync(ct);

        // The row lock makes a second Orders instance wait instead of sending the same message or overtaking it.
        await using var select = new NpgsqlCommand(
            "SELECT id, topic, key, payload FROM outbox WHERE sent_at IS NULL ORDER BY id LIMIT 1 FOR UPDATE",
            connection, transaction);
        long id;
        string topic;
        Message<string, string> message;
        await using (var reader = await select.ExecuteReaderAsync(ct))
        {
            if (!await reader.ReadAsync(ct))
            {
                return false;
            }
            id = reader.GetInt64(0);
            topic = reader.GetString(1);
            message = new Message<string, string> { Key = reader.GetString(2), Value = reader.GetString(3) };
        }

        await producer.ProduceAsync(topic, message, ct); // returns once Kafka has stored the message

        await using var update = new NpgsqlCommand("UPDATE outbox SET sent_at = now() WHERE id = $1", connection, transaction)
        {
            Parameters = { new() { Value = id } }
        };
        await update.ExecuteNonQueryAsync(ct);
        await transaction.CommitAsync(ct);
        return true;
    }
}
