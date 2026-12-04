namespace Asyncomnia.Messaging.SqlServer.IntegrationTests.TestDoubles;

internal sealed record OrderCreatedEvent(Guid OrderId) : IEvent;
