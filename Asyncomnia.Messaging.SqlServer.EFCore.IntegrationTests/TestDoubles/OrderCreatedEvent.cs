using Asyncomnia.Messaging;

namespace Asyncomnia.Messaging.SqlServer.EFCore.IntegrationTests.TestDoubles;

internal sealed record OrderCreatedEvent(Guid OrderId) : IEvent;
