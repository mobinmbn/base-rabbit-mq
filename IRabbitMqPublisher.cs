namespace Shared.Messaging;

public interface IRabbitMqPublisher
{
    Task Publish<T>(T message, string exchangeName, string routingKey, CancellationToken cancellationToken = default);
}