using Confluent.Kafka;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Npgsql;
using Orders;
using System.Text.Json;

var builder = WebApplication.CreateBuilder(args);

var connectionString = builder.Configuration.GetConnectionString("Db")
    ?? throw new InvalidOperationException("ConnectionStrings:Db is not set. See README.");
var bootstrapServers = builder.Configuration["Kafka:BootstrapServers"]
    ?? throw new InvalidOperationException("Kafka:BootstrapServers is not set.");

// Capped so that all services together stay below Postgres's default of 100 connections.
var database = new NpgsqlConnectionStringBuilder(connectionString) { MaxPoolSize = 20 };
builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(database.ConnectionString));
builder.Services.AddSingleton<IAdminClient>(_ =>
    new AdminClientBuilder(new AdminClientConfig { BootstrapServers = bootstrapServers }).Build());
builder.Services.AddSingleton<IProducer<string, string>>(_ =>
    new ProducerBuilder<string, string>(new ProducerConfig
    {
        BootstrapServers = bootstrapServers,
        EnableIdempotence = true, // the client's own retries neither duplicate nor reorder messages
        LingerMs = 0, // the outbox sends one message at a time, so waiting to fill a batch only adds delay
        MessageTimeoutMs = 5000 // give up quickly if Kafka is down; the outbox tries again
    }).Build());
builder.Services.AddHostedService<OutboxPublisher>();

builder.Services.AddHealthChecks()
    .AddCheck<DatabaseHealthCheck>("database")
    .AddCheck<KafkaHealthCheck>("kafka");

var app = builder.Build();

app.MapHealthChecks("/health", new HealthCheckOptions
{
    ResponseWriter = (context, report) => context.Response.WriteAsJsonAsync(new
    {
        status = report.Status.ToString(),
        checks = report.Entries.ToDictionary(e => e.Key, e => e.Value.Status.ToString())
    })
});

app.MapOrderEndpoints();

if (app.Environment.IsDevelopment())
{
    // Creates the tables. Safe to run again.
    var schema = await File.ReadAllTextAsync(Path.Combine(app.Environment.ContentRootPath, "db", "schema.sql"));
    await using (var command = app.Services.GetRequiredService<NpgsqlDataSource>().CreateCommand(schema))
    {
        await command.ExecuteNonQueryAsync();
    }

    app.MapPost("/debug/ping", async (IProducer<string, string> producer, CancellationToken ct) =>
    {
        var id = Guid.NewGuid();
        var value = JsonSerializer.Serialize(new { type = "Ping", id, sentAt = DateTimeOffset.UtcNow });

        var result = await producer.ProduceAsync(
            "payment.commands", new Message<string, string> { Key = id.ToString(), Value = value }, ct);

        return Results.Ok(new { id, partition = result.Partition.Value, offset = result.Offset.Value });
    });
}

app.Run();
