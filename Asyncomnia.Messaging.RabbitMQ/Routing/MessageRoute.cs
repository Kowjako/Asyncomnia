using Asyncomnia.Messaging.Contracts;

namespace Asyncomnia.Messaging.RabbitMQ.Routing;

internal sealed record MessageRoute(string ExchangeName, string RoutingKey)
{
    // events/clients/client-created -> exchange "events/clients", routing key "client-created"
    public static MessageRoute From(MessageContract contract)
    {
        return new MessageRoute($"{contract.KindSegment}/{contract.Group}", contract.Name);
    }
}