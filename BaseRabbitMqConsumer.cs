using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Polly;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Shared.Messaging;

public abstract class BaseRabbitMqConsumer<T>(
    IConfiguration config,
    ILogger<BaseRabbitMqConsumer<T>> logger
) : BackgroundService, IBaseRabbitMqConsumer<T>
{
    public abstract string RoutingKey { get; }

    public virtual string QueueName =>
        config.GetSection("RabbitMq")["QueueName"] ?? throw new InvalidOperationException();

    public virtual string ExchangeName =>
        config.GetSection("RabbitMq")["ExchangeName"] ?? throw new InvalidOperationException();

    public virtual string ExchangeType => RabbitMQ.Client.ExchangeType.Topic;
    public virtual bool AutoAck => false; // default to manual ACK

    public abstract Task HandleMessageAsync(T message, ulong deliveryTag, IChannel channel);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var factory = new ConnectionFactory
        {
            HostName = config.GetSection("RabbitMq")["HostName"] ?? throw new InvalidOperationException(),
            UserName = config.GetSection("RabbitMq")["UserName"] ?? throw new InvalidOperationException(),
            Password = config.GetSection("RabbitMq")["Password"] ?? throw new InvalidOperationException()
        };

        var connection = await factory.CreateConnectionAsync(stoppingToken);
        var channel = await connection.CreateChannelAsync(cancellationToken: stoppingToken);

        logger.LogInformation("[RabbitMQ] Connected. Queue: {Queue}, Exchange: {Exchange}, RoutingKey: {Key}",
            QueueName, ExchangeName, RoutingKey);

        await channel.ExchangeDeclareAsync(ExchangeName, ExchangeType, durable: true, cancellationToken: stoppingToken);
        await channel.QueueDeclareAsync(QueueName, durable: true, exclusive: false, autoDelete: false,
            cancellationToken: stoppingToken);
        await channel.QueueBindAsync(QueueName, ExchangeName, RoutingKey, cancellationToken: stoppingToken);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            try
            {
                var body = ea.Body.ToArray();
                var json = Encoding.UTF8.GetString(body);

                if (string.IsNullOrWhiteSpace(json))
                {
                    logger.LogWarning("Empty message received");
                    return;
                }

                var message = JsonSerializer.Deserialize<T>(json);

                if (message == null)
                {
                    logger.LogWarning("Deserialization failed. JSON: {Json}", json);
                    return;
                }

                await ExecuteWithRetryAsync(() => HandleMessageAsync(message, ea.DeliveryTag, channel), stoppingToken);

                if (!AutoAck)
                {
                    await channel.BasicAckAsync(ea.DeliveryTag, multiple: false, cancellationToken: stoppingToken);
                }
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Error processing message");

                if (!AutoAck)
                {
                    await channel.BasicNackAsync(ea.DeliveryTag, multiple: false,
                        requeue: true, cancellationToken: stoppingToken);
                }
            }
        };

        await channel.BasicConsumeAsync(QueueName, AutoAck, consumer, stoppingToken);

        stoppingToken.Register(() =>
        {
            logger.LogInformation("Shutdown requested for consumer on queue: {Queue}", QueueName);
        });

        await Task.Delay(Timeout.Infinite, stoppingToken);

        await channel.CloseAsync(stoppingToken);
        await connection.CloseAsync(stoppingToken);
    }

    private async Task ExecuteWithRetryAsync(Func<Task> action, CancellationToken ct)
    {
        var policy = Policy
            .Handle<Exception>()
            .WaitAndRetryAsync(
                retryCount: 3,
                sleepDurationProvider: attempt => TimeSpan.FromSeconds(Math.Pow(2, attempt)), // exponential
                onRetry: (exception, timespan, attempt, _) =>
                {
                    logger.LogWarning(exception,
                        "Retry attempt {Attempt}. Waiting {Delay} before next try...",
                        attempt, timespan);
                });

        await policy.ExecuteAsync(async _ => { await action(); }, ct);
    }
}