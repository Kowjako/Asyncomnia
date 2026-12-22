using Asyncomnia.Messaging.RabbitMQ.Infrastructure.Amqp.Channels;
using Asyncomnia.Messaging.RabbitMQ.Infrastructure.Amqp.Connection;
using Microsoft.Extensions.Logging;

namespace Asyncomnia.Messaging.RabbitMQ.Consumer;

internal interface IRabbitMqQueueConsumerFactory
{
    Task<IAsyncDisposable> StartAsync(RabbitMqSubscription subscription, CancellationToken token = default);
}

internal sealed class RabbitMqQueueConsumerFactory(IRabbitMqChannelFactory channelFactory,
    IRabbitMqConnectionProvider connectionProvider,
    RabbitMqMessageConsumer messageConsumer,
    ILogger<RabbitMqSubscriptionConsumer> logger) : IRabbitMqQueueConsumerFactory
{
    private readonly IRabbitMqChannelFactory _channelFactory = channelFactory
        ?? throw new ArgumentNullException(nameof(channelFactory));

    private readonly RabbitMqMessageConsumer _messageConsumer = messageConsumer
        ?? throw new ArgumentNullException(nameof(messageConsumer));

    private readonly IRabbitMqConnectionProvider _connectionProvider = connectionProvider
       ?? throw new ArgumentNullException(nameof(connectionProvider));

    private readonly ILogger<RabbitMqSubscriptionConsumer> _logger = logger
       ?? throw new ArgumentNullException(nameof(logger));

    public async Task<IAsyncDisposable> StartAsync(RabbitMqSubscription subscription, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(subscription);
        token.ThrowIfCancellationRequested();

        var consumer = new RabbitMqSubscriptionConsumer(
            subscription, _channelFactory, _connectionProvider, _messageConsumer, _logger);

        try
        {
            await consumer.StartAsync(token);
            return consumer;
        }
        catch
        {
            await consumer.DisposeAsync();
            throw;
        }
    }
}
