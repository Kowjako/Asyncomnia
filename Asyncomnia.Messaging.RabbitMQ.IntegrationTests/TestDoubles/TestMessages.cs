namespace Asyncomnia.Messaging.RabbitMQ.IntegrationTests.TestDoubles;

[MessageContract("clients", "client-created")]
internal sealed record ClientCreatedEvent(Guid ClientId, string Name) : IEvent;

[MessageContract("clients", "client-contract-signed")]
internal sealed record ClientContractSignedEvent(Guid ClientId, string ContractNumber) : IEvent;

[MessageContract("unhandled-events", "unhandled-integration")]
internal sealed record UnhandledIntegrationEvent(Guid EventId) : IEvent;

[MessageContract("dropped-events", "dropped-integration")]
internal sealed record DroppedIntegrationEvent(Guid EventId) : IEvent;

[MessageContract("unhandled-jobs", "start-unhandled-job")]
internal sealed record StartUnhandledJobCommand(Guid JobId) : ICommand;

[MessageContract("long-work-job", "start-long-work-job")]
internal sealed record StartLongWorkJobCommand(Guid JobId) : ICommand;