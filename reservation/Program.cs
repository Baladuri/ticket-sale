using Confluent.Kafka;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Npgsql;
using Reservation;

var builder = WebApplication.CreateBuilder(args);

var connectionString = builder.Configuration.GetConnectionString("Db")
    ?? throw new InvalidOperationException("ConnectionStrings:Db is not set. See README.");
var bootstrapServers = builder.Configuration["Kafka:BootstrapServers"]
    ?? throw new InvalidOperationException("Kafka:BootstrapServers is not set.");

// Capped below Postgres's default of 100 connections; extra requests wait for a free one.
var database = new NpgsqlConnectionStringBuilder(connectionString) { MaxPoolSize = 50 };
builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(database.ConnectionString));
builder.Services.AddSingleton<SeatHolds>();
builder.Services.AddSingleton<IAdminClient>(_ =>
    new AdminClientBuilder(new AdminClientConfig { BootstrapServers = bootstrapServers }).Build());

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
app.MapSeatEndpoints();

if (app.Environment.IsDevelopment())
{
    // Creates the table and seed seats. Both scripts are safe to run again.
    var dataSource = app.Services.GetRequiredService<NpgsqlDataSource>();
    foreach (var file in new[] { "schema.sql", "seed.sql" })
    {
        var sql = await File.ReadAllTextAsync(Path.Combine(app.Environment.ContentRootPath, "db", file));
        await using var command = dataSource.CreateCommand(sql);
        await command.ExecuteNonQueryAsync();
    }
}

app.Run();
