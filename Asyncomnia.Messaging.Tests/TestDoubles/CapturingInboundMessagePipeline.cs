using Asyncomnia.Messaging.Inbound;

namespace Asyncomnia.Messaging.Tests.TestDoubles;

internal sealed class CapturingInboundMessagePipeline : IInboundMessagePipeline
{
    public Task HandleAsync(InboundMessageContext context, CancellationToken token = default)
    {
        return Task.CompletedTask;
    }
}