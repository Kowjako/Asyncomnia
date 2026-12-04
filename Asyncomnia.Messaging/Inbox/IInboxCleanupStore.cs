namespace Asyncomnia.Messaging.Inbox;

public interface IInboxCleanupStore
{
    Task<int> DeleteExpiredAsync(DateTimeOffset expiresBefore, int batchSize, CancellationToken token = default);
}
