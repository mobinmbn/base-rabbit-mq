using Microsoft.Extensions.Logging;
using Polly;
using Polly.Retry;

namespace Shared.Messaging;

public class RetryRabbitMqPublisherDecorator : IRabbitMqPublisher
{
    private readonly IRabbitMqPublisher _inner;
    private readonly AsyncRetryPolicy _retryPolicy;

    public RetryRabbitMqPublisherDecorator(
        IRabbitMqPublisher inner,
        ILogger<RetryRabbitMqPublisherDecorator> logger
    )
    {
        _inner = inner;

        _retryPolicy = Policy
            .Handle<Exception>()
            .WaitAndRetryAsync(
                retryCount: 3,
                sleepDurationProvider: retryAttempt => TimeSpan.FromSeconds(Math.Pow(2, retryAttempt)), // 2s, 4s, 8s
                onRetry: (exception, timeSpan, retryCount, _) =>
                {
                    logger.LogWarning("Retry {RetryCount} after {Delay}s due to: {Message}",
                        retryCount, timeSpan.TotalSeconds, exception.Message);
                });
    }

    public async Task Publish<T>(T message, string exchangeName, string routingKey,
        CancellationToken cancellationToken = default)
    {
        await _retryPolicy.ExecuteAsync(
            async ct => { await _inner.Publish(message, exchangeName, routingKey, ct); },
            cancellationToken
        );
    }
}