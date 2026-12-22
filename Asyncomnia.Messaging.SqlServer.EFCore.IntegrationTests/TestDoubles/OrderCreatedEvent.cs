using Asyncomnia.Messaging;

namespace Asyncomnia.Messaging.SqlServer.EFCore.IntegrationTests.TestDoubles;

[MessageContract("orders", "order-created")]
internal sealed record OrderCreatedEvent(Guid OrderId) : IEvent;
