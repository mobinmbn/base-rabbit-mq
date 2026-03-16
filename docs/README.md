# Shared RabbitMQ Messaging Library

This project provides a reusable, robust RabbitMQ messaging abstraction for .NET applications. It includes:

- **BaseRabbitMqConsumer<T>**: A generic background service to consume messages from RabbitMQ with retry and error
  handling.
- **RabbitMqPublisher**: A reliable publisher to send messages to RabbitMQ exchanges with retry support.
- **RetryRabbitMqPublisherDecorator**: A Polly-based retry decorator for publishing.
- Configuration via `appsettings.json` (HostName, UserName, Password, ExchangeName, QueueName).
- Easy service registration via an extension method.

---

## Features

- Background consumer running as a hosted service.
- Automatic connection, channel management, and queue binding.
- Configurable routing keys, exchanges, queues, and acknowledgement behavior.
- JSON serialization/deserialization of messages.
- Retry policies for handling transient errors during consumption and publishing.
- Logging of all key operations and error conditions.

---

## Getting Started

### 1. Add Configuration

Add the RabbitMQ settings to your `appsettings.json` or equivalent:

```json
{
  "RabbitMq": {
    "HostName": "your-rabbitmq-host",
    "UserName": "your-username",
    "Password": "your-password",
    "ExchangeName": "your-exchange-name",
    "QueueName": "your-queue-name"
  }
}
```

### 2. Register Services

In your Program.cs or wherever you configure DI:

```csharp
builder.Services.AddBaseRabbitMq(builder.Configuration);
```

You can add your consumers manually as hosted services:

```csharp
builder.Services.AddHostedService<YourConcreteConsumer>();
```

### 3. Implement a Consumer

Create a consumer by inheriting from BaseRabbitMqConsumer<TMessage> and implement:

RoutingKey property

HandleMessageAsync(TMessage message, ulong deliveryTag, IChannel channel)

Example:

```csharp
public class ExampleConsumer : BaseRabbitMqConsumer<MyMessage>
{
    public override string RoutingKey => "example.key";
    public override string ExchangeName => "exchange";
    public override string QueueName => "queue";
    public override bool AutoAck => true;

    public override async Task HandleMessageAsync(MyMessage message, ulong deliveryTag, IChannel channel)
    {
        // Handle your message logic here
        
        // Ack message manually if AutoAck is false
        await channel.BasicAckAsync(deliveryTag, false);
    }
}
```

### 4. Publishing Messages

Inject IRabbitMqPublisher and call:

```csharp
await publisher.Publish(myMessage, "exchangeName", "your.routing.key", cancellationToken);
```

## Notes

Retry policies use exponential backoff (2s, 4s, 8s).

Consumer does manual acknowledgement by default (AutoAck = false) to ensure reliable processing.

The library uses System.Text.Json for serialization.

Decorator pattern is used for retrying message publishing transparently.

---

## Troubleshooting

- Make sure RabbitMQ is reachable with the provided hostname and credentials.

- Ensure the exchange and queue names exist or let the consumer/publisher create them.

- Check logs for detailed errors and retry attempts.

## License

MIT License. Feel free to modify and use it in your projects.