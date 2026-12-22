namespace Asyncomnia.Messaging.Tests.TestDoubles;

[MessageContract("tests", "test-event")]
internal sealed record TestEvent(string Value) : IEvent;

[MessageContract("tests", "test-command")]
internal sealed record TestCommand(string Value) : ICommand;

internal static class TestEnvelopeFactory
{
    public static MessageEnvelope<TMessage> Create<TMessage>(TMessage message) where TMessage : class, IMessage
    {
        var metadata = new MessageMetadata(Guid.NewGuid(), DateTimeOffset.UtcNow);

        return new MessageEnvelope<TMessage>(message, metadata);
    }
}
