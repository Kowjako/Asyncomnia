using Asyncomnia.Messaging.Contracts;
using Asyncomnia.Messaging.Internal.Serialization;
using Asyncomnia.Messaging.Outbound;

namespace Asyncomnia.Messaging.Outbox;

internal sealed class OutboxMessagePipeline(MessageJsonSerializer serializer, IOutboxWriter writer) : IOutboundMessagePipeline
{
    public Task PublishAsync<TEvent>(MessageEnvelope<TEvent> envelope, CancellationToken cancellationToken = default)
       where TEvent : class, IEvent
    {
        return WriteAsync(envelope, cancellationToken);
    }

    public Task SendAsync<TCommand>(MessageEnvelope<TCommand> envelope, CancellationToken cancellationToken = default)
        where TCommand: class, ICommand
    {
        return WriteAsync(envelope, cancellationToken);
    }

    private Task WriteAsync<TMessage>(MessageEnvelope<TMessage> envelope, CancellationToken cancellationToken = default)
        where TMessage: class, IMessage
    {
        ArgumentNullException.ThrowIfNull(envelope);

        var contractType = MessageContractResolver.Resolve(envelope.Message.GetType()).Id;
        var messageJson = serializer.SerializeToString(envelope.Message);

        var outboxMessage = new OutboxMessage(envelope.Metadata.MessageId,
            contractType, messageJson, envelope.Metadata.CorrelationId, envelope.Metadata.CreatedAt)
        {
            Headers = envelope.Metadata.Headers
        };

        return writer.WriteAsync(outboxMessage, cancellationToken);
    }
}