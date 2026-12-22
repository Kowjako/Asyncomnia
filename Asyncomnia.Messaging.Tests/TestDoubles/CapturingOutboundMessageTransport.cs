using Asyncomnia.Messaging.Transport;

namespace Asyncomnia.Messaging.Tests.TestDoubles;

internal sealed class CapturingOutboundMessageTransport : IOutboundTransport
{
    public OutboundMessage? Message { get; private set; }

    public CancellationToken CancellationToken { get; private set; }

    public int DispatchCalls { get; private set; }

    public Task DispatchAsync(OutboundMessage message, CancellationToken token = default)
    {
        Message = message;
        CancellationToken = token;
        DispatchCalls++;

        return Task.CompletedTask;
    }
}