using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;

namespace Shared.Messaging;

public class RabbitMqPublisher(IConfiguration config, ILogger<RabbitMqPublisher> logger)
    : IRabbitMqPublisher
{
    public async Task Publish<T>(T message, string exchangeName, string routingKey,
        CancellationToken cancellationToken = default)
    {
        var factory = new ConnectionFactory
        {
            HostName = config.GetSection("RabbitMq")["HostName"] ?? throw new InvalidOperationException(),
            UserName = config.GetSection("RabbitMq")["UserName"] ?? throw new InvalidOperationException(),
            Password = config.GetSection("RabbitMq")["Password"] ?? throw new InvalidOperationException()
        };

        try
        {
            await using var connection = await factory.CreateConnectionAsync(cancellationToken);
            await using var channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken);

            channel.BasicReturnAsync += (_, ea) =>
            {
                logger.LogWarning("Message was returned from RabbitMQ!");
                logger.LogWarning(
                    "Reply Code: {ReplyCode}, Reply Text: {ReplyText}, Exchange: {Exchange}, Routing Key: {RoutingKey}",
                    ea.ReplyCode, ea.ReplyText, ea.Exchange, ea.RoutingKey);

                return Task.CompletedTask;
            };

            await channel.ExchangeDeclareAsync(
                exchange: exchangeName,
                type: ExchangeType.Topic,
                durable: true,
                cancellationToken: cancellationToken
            );

            var json = JsonSerializer.Serialize(message);
            var body = Encoding.UTF8.GetBytes(json);

            var props = new BasicProperties
            {
                Persistent = true
            };

            await channel.BasicPublishAsync(
                exchange: exchangeName,
                routingKey: routingKey,
                mandatory: true,
                body: body,
                basicProperties: props,
                cancellationToken: cancellationToken
            );

            logger.LogInformation(
                "Message published to Exchange '{Exchange}' with RoutingKey '{RoutingKey}'. Message: {Message}",
                exchangeName,
                routingKey,
                json
            );
        }
        catch (Exception ex)
        {
            logger.LogError(
                ex,
                "Error publishing message to RabbitMQ with RoutingKey '{RoutingKey}'",
                routingKey
            );
            throw;
        }
    }
}