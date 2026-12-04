namespace Asyncomnia.Messaging.Sagas.Persistence;

public interface ISagaCleanupStore
{
    Task<int> DeleteFinalizedAsync(TimeSpan finalizedSagaRetention, int batchSize, CancellationToken token = default);
}
