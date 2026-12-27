using Confluent.Kafka;

namespace Payment;

public sealed class PaymentCommandsConsumer(IConfiguration configuration, ILogger<PaymentCommandsConsumer> logger)
    : BackgroundService
{
    private const string Topic = "payment.commands";

    // In .NET 10 all of ExecuteAsync runs in the background, so the blocking Consume call is fine here.
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = configuration["Kafka:BootstrapServers"],
            GroupId = "payment",
            // Only used when the group has no committed offset yet: start at the oldest message.
            AutoOffsetReset = AutoOffsetReset.Earliest,
            // We commit ourselves, after the message has been handled.
            EnableAutoCommit = false
        };

        using var consumer = new ConsumerBuilder<Ignore, string>(config).Build();
        consumer.Subscribe(Topic);

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    var result = consumer.Consume(stoppingToken);

                    logger.LogInformation("Received from {Topic} partition {Partition} offset {Offset}: {Value}",
                        result.Topic, result.Partition.Value, result.Offset.Value, result.Message.Value);

                    consumer.Commit(result);
                }
                catch (KafkaException ex)
                {
                    // For example: the topic does not exist until the first message is produced.
                    logger.LogWarning("Kafka error: {Reason}", ex.Error.Reason);
                    await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken);
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Normal shutdown.
        }
        finally
        {
            consumer.Close(); // leave the group now instead of waiting for the session to time out
        }
    }
}
