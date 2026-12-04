namespace Asyncomnia.Messaging.Outbox;

public interface IOutboxWriter
{
    Task WriteAsync(OutboxMessage message, CancellationToken token = default);
}