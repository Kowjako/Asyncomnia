using System.Collections.Frozen;
using Asyncomnia.Messaging.Contracts;
using Asyncomnia.Messaging.Dispatching;
using Asyncomnia.Messaging.RabbitMQ.Routing;
using Microsoft.Extensions.Options;

namespace Asyncomnia.Messaging.RabbitMQ.Consumer;

internal sealed class RabbitMqSubscriptionResolver(
    IMessageDispatchCatalog catalog,
    IOptions<RabbitMqConsumerOptions> options,
    IOptions<RabbitMqOptions> rabbitMqOptions)
{
    private readonly IMessageDispatchCatalog _handlerCatalog = catalog
        ?? throw new ArgumentNullException(nameof(catalog));

    private readonly RabbitMqConsumerOptions _options = options?.Value
        ?? throw new ArgumentNullException(nameof(options));

    private readonly RabbitMqOptions _rabbitMqOptions = rabbitMqOptions?.Value
        ?? throw new ArgumentNullException(nameof(rabbitMqOptions));

    public IReadOnlyCollection<RabbitMqSubscription> Resolve()
    {
        var routedMessages = _handlerCatalog.MessageTypes
            .Select(messageType =>
            {
                var contract = MessageContractResolver.Resolve(messageType);
                return (MessageType: messageType, Contract: contract, Route: MessageRoute.From(contract));
            })
            .ToArray();

        return routedMessages.GroupBy(x => x.Route.ExchangeName, StringComparer.Ordinal)
                             .Select(g => new RabbitMqSubscription
                             {
                                 ExchangeName = g.Key,
                                 QueueName = $"{g.Key}/subscription/{_options.EndpointName}",
                                 Bindings = g.Select(x => (x.MessageType, x.Route.RoutingKey))
                                             .OrderBy(x => x.RoutingKey)
                                             .ToFrozenDictionary(x => x.MessageType, x => x.RoutingKey),
                                 Settings = _options.GetSubscriptionSettings(g.Key),
                                 UseUnroutableFallback =
                                     _rabbitMqOptions.CaptureUnroutableEvents &&
                                     g.All(x => x.Contract.Kind == MessageKind.Event)
                             })
                             .OrderBy(x => x.ExchangeName, StringComparer.Ordinal)
                             .ToArray();
    }
}
