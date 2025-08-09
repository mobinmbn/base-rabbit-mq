using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace Shared.Messaging;

public static class RabbitMqServiceCollectionExtensions
{
    public static IServiceCollection AddBaseRabbitMq(this IServiceCollection services, IConfiguration config)
    {
        services.AddSingleton<IRabbitMqPublisher, RabbitMqPublisher>();
        services.Decorate<IRabbitMqPublisher, RetryRabbitMqPublisherDecorator>();

        return services;
    }
}