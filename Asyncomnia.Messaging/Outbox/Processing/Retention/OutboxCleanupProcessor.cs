using Asyncomnia.Messaging.Outbox;
using Microsoft.Extensions.Options;

namespace Asyncomnia.Messaging.Outbox.Processing.Retention;

internal sealed class OutboxCleanupProcessor(IOutboxCleanupStore store, IOptions<OutboxOptions> options)
{
    private readonly OutboxOptions _options = options.Value;

    public Task<int> ProcessBatchAsync(CancellationToken token = default)
    {
        return store.DeleteExpiredAsync(_options.ProcessedMessageRetention, _options.FailedMessageRetention,
            _options.CleanupBatchSize, token);
    }
}