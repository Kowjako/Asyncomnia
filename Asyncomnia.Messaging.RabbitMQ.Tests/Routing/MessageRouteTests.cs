using Asyncomnia.Messaging.Contracts;
using Asyncomnia.Messaging.RabbitMQ.Routing;

namespace Asyncomnia.Messaging.RabbitMQ.Tests.Routing;

public sealed class MessageRouteTests
{
    [Fact]
    public void From_ForEventContract_ReturnsEventsExchangeAndContractNameAsRoutingKey()
    {
        var route = MessageRoute.From(new MessageContract(MessageKind.Event, "clients", "client-created"));

        Assert.Equal("events/clients", route.ExchangeName);
        Assert.Equal("client-created", route.RoutingKey);
    }

    [Fact]
    public void From_ForCommandContract_ReturnsCommandsExchangeAndContractNameAsRoutingKey()
    {
        var route = MessageRoute.From(new MessageContract(MessageKind.Command, "long-work-job", "start-long-work-job"));

        Assert.Equal("commands/long-work-job", route.ExchangeName);
        Assert.Equal("start-long-work-job", route.RoutingKey);
    }
}
