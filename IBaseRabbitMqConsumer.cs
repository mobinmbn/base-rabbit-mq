using RabbitMQ.Client;

namespace Shared.Messaging;

public interface IBaseRabbitMqConsumer<in T>
{
    string RoutingKey { get; }
    string? QueueName { get; }
    string? ExchangeName { get; }
    string ExchangeType { get; }
    bool AutoAck { get; }
    Task HandleMessageAsync(T message, ulong deliveryTag, IChannel channel);
}