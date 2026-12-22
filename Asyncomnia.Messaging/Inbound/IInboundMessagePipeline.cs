namespace Asyncomnia.Messaging.Inbound;

public interface IInboundMessagePipeline
{
    Task HandleAsync(InboundMessageContext context, CancellationToken token = default);
}