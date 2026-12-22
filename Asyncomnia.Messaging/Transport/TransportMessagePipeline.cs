using Asyncomnia.Messaging.Contracts;
using Asyncomnia.Messaging.Internal.Serialization;
using Asyncomnia.Messaging.Outbound;

namespace Asyncomnia.Messaging.Transport;

internal sealed class TransportMessagePipeline(IOutboundTransport transport, MessageJsonSerializer serializer) : IOutboundMessagePipeline
{
    public Task PublishAsync<TEvent>(MessageEnvelope<TEvent> envelope, CancellationToken cancellationToken = default)
        where TEvent : class, IEvent
    {
        return DispatchAsync(envelope, cancellationToken);
    }

    public Task SendAsync<TCommand>(MessageEnvelope<TCommand> envelope, CancellationToken cancellationToken = default)
        where TCommand : class, ICommand
    {
        return DispatchAsync(envelope, cancellationToken);
    }

    private Task DispatchAsync<TMessage>(MessageEnvelope<TMessage> envelope, CancellationToken cancellationToken)
        where TMessage : class, IMessage
    {
        ArgumentNullException.ThrowIfNull(envelope);

        var contract = MessageContractResolver.Resolve(envelope.Message.GetType());
        var body = serializer.SerializeToUtf8Bytes(envelope.Message);

        return transport.DispatchAsync(new OutboundMessage(contract.Id, body, envelope.Metadata), cancellationToken);
    }
}