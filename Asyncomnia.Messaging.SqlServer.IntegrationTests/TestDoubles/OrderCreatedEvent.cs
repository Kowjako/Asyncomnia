namespace Asyncomnia.Messaging.SqlServer.IntegrationTests.TestDoubles;

[MessageContract("orders", "order-created")]
internal sealed record OrderCreatedEvent(Guid OrderId) : IEvent;
