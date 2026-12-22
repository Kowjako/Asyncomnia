namespace Asyncomnia.Messaging.RabbitMQ.Tests.TestDoubles;

[MessageContract("clients", "client-created")]
internal sealed record ClientCreatedEvent(string ClientName) : IEvent;

[MessageContract("clients", "client-contract-signed")]
internal sealed record ClientContractSignedEvent(Guid ClientId) : IEvent;

[MessageContract("long-work-job", "start-long-work-job")]
internal sealed record StartLongWorkJobCommand(Guid JobId) : ICommand;

[MessageContract("http", "http-response-received")]
internal sealed record HTTPResponseReceivedEvent(int StatusCode) : IEvent;

internal sealed record NonAsyncomniaMessage;