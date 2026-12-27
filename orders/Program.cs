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

builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(connectionString));
builder.Services.AddSingleton<IAdminClient>(_ =>
    new AdminClientBuilder(new AdminClientConfig { BootstrapServers = bootstrapServers }).Build());
builder.Services.AddSingleton<IProducer<Null, string>>(_ =>
    new ProducerBuilder<Null, string>(new ProducerConfig
    {
        BootstrapServers = bootstrapServers,
        MessageTimeoutMs = 5000 // fail the request quickly if Kafka is down
    }).Build());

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

if (app.Environment.IsDevelopment())
{
    app.MapPost("/debug/ping", async (IProducer<Null, string> producer, CancellationToken ct) =>
    {
        var id = Guid.NewGuid();
        var value = JsonSerializer.Serialize(new { type = "Ping", id, sentAt = DateTimeOffset.UtcNow });

        var result = await producer.ProduceAsync(
            "payment.commands", new Message<Null, string> { Value = value }, ct);

        return Results.Ok(new { id, partition = result.Partition.Value, offset = result.Offset.Value });
    });
}

app.Run();
