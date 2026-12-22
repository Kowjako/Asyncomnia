using Asyncomnia.Messaging.Contracts;
using Asyncomnia.Messaging.RabbitMQ.Infrastructure.Amqp.Publishing;
using Asyncomnia.Messaging.RabbitMQ.Infrastructure.Amqp.Serialization;
using Asyncomnia.Messaging.RabbitMQ.Infrastructure.Amqp.Topology;
using Asyncomnia.Messaging.RabbitMQ.Routing;
using Asyncomnia.Messaging.Transport;
using Microsoft.Extensions.Options;

namespace Asyncomnia.Messaging.RabbitMQ.Transport;

internal sealed class RabbitMqOutboundTransport : IOutboundTransport
{
    private readonly IRabbitMqExchangeCreator _exchangeCreator;
    private readonly IRabbitMqPublisher _rabbitMqPublisher;
    private readonly RabbitMqOptions _rabbitMqOptions;

    public RabbitMqOutboundTransport(
        IRabbitMqExchangeCreator exchangeCreator,
        IRabbitMqPublisher rabbitMqPublisher,
        IOptions<RabbitMqOptions> options)
    {
        _exchangeCreator = exchangeCreator ?? throw new ArgumentNullException(nameof(exchangeCreator));
        _rabbitMqPublisher = rabbitMqPublisher ?? throw new ArgumentNullException(nameof(rabbitMqPublisher));
        _rabbitMqOptions = options?.Value ?? throw new ArgumentNullException(nameof(options));
    }

    public async Task DispatchAsync(OutboundMessage message, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        token.ThrowIfCancellationRequested();

        var contract = MessageContract.Parse(message.ContractType);
        var route = MessageRoute.From(contract);
        var isEvent = contract.Kind == MessageKind.Event;

        // Events: no mandatory, unroutable ones are captured by the alternate exchange.
        // Commands: mandatory, a command without a consumer fails the publish.
        var useUnroutableFallback = isEvent && _rabbitMqOptions.CaptureUnroutableEvents;
        await _exchangeCreator.EnsureDeclaredAsync(route.ExchangeName, useUnroutableFallback, token);

        var properties = RabbitMqMessagePropertiesMapper.MapToBrokerProperties(message.ContractType, message.Metadata);

        await _rabbitMqPublisher.PublishAsync(
            exchange: route.ExchangeName,
            routingKey: route.RoutingKey,
            mandatory: !isEvent,
            properties,
            message.Body,
            token);
    }
}
