using Asyncomnia.Messaging.Inbound;

namespace Asyncomnia.Messaging.Inbox;

internal sealed class InboxMessagePipeline(
    HandlerMessagePipeline next,
    IInboxWriter writer,
    IInboundTransaction transaction,
    TimeProvider timeProvider) : IInboundMessagePipeline
{
    private readonly HandlerMessagePipeline _next =
        next ?? throw new ArgumentNullException(nameof(next));

    private readonly IInboxWriter _writer =
        writer ?? throw new ArgumentNullException(nameof(writer));

    private readonly IInboundTransaction _transaction =
        transaction ?? throw new ArgumentNullException(nameof(transaction));

    private readonly TimeProvider _timeProvider =
        timeProvider ?? throw new ArgumentNullException(nameof(timeProvider));

    public async Task HandleAsync(InboundMessageContext context, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(context);

        var inboxMessage = new InboxMessage(
            context.Metadata.MessageId, 
            context.ConsumerId, 
            context.ContractType, 
            _timeProvider.GetUtcNow());

        await _transaction.BeginAsync(token);

        var committed = false;

        try
        {
            var written = await _writer.TryAddAsync(inboxMessage, token);

            if (!written)
            {
                return;
            }

            await _next.HandleAsync(context, token);

            await _transaction.CommitAsync(token);
            committed = true;
        }
        finally
        {
            if (!committed)
            {
                await _transaction.RollbackAsync(CancellationToken.None);
            }
        }
    }
}
