namespace Asyncomnia.Messaging.Transport;

public interface IOutboundTransport
{
    Task DispatchAsync(OutboundMessage message, CancellationToken token = default);
}