using Asyncomnia.Messaging.Inbox;
using Asyncomnia.Messaging.Outbox;
using Asyncomnia.Messaging.Sagas;
using Asyncomnia.Messaging.Sagas.Persistence;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Asyncomnia.Messaging.Retention;

internal sealed class RetentionBackgroundService(
    IEnumerable<IRetentionOptions> cleanups,
    IServiceScopeFactory scopeFactory,
    TimeProvider timeProvider,
    ILogger<RetentionBackgroundService> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var stopAll = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);

        await Task.WhenAll(cleanups
            .DistinctBy(options => options.GetType())
            .Select(options => RunAsync(options, stopAll)));
    }

    private async Task RunAsync(IRetentionOptions options, CancellationTokenSource stopAll)
    {
        var token = stopAll.Token;

        try
        {
            if (!options.CleanupEnabled)
            {
                logger.LogInformation("{CleanupName} cleanup worker is disabled", options.Name);
                return;
            }

            await Task.Yield();
            logger.LogInformation("{CleanupName} cleanup worker started", options.Name);

            while (!token.IsCancellationRequested)
            {
                var deletedCount = await DeleteBatchAsync(options, token);

                if (deletedCount < options.CleanupBatchSize)
                {
                    await Task.Delay(options.CleanupInterval, timeProvider, token);
                }
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            // The host or another cleanup task requested shutdown.
        }
        catch (Exception exception)
        {
            logger.LogError(exception, "{CleanupName} cleanup worker stopped unexpectedly", options.Name);

            try
            {
                await stopAll.CancelAsync();
            }
            catch (Exception cancellationException)
            {
                logger.LogError(cancellationException, "Stopping retention tasks failed");
            }

            throw;
        }
    }

    private async Task<int> DeleteBatchAsync(IRetentionOptions options, CancellationToken token)
    {
        await using var scope = scopeFactory.CreateAsyncScope();
        var services = scope.ServiceProvider;

        var deletion = options switch
        {
            InboxOptions inbox => DeleteInboxAsync(services.GetRequiredService<IInboxCleanupStore>(), inbox, token),
            OutboxOptions outbox => DeleteOutboxAsync(services.GetRequiredService<IOutboxCleanupStore>(), outbox, token),
            SagaOptions saga => DeleteSagasAsync(services.GetRequiredService<ISagaCleanupStore>(), saga, token),
            _ => throw new InvalidOperationException($"Unsupported retention options type '{options.GetType().FullName}'.")
        };

        try
        {
            return await deletion;
        }
        catch (Exception exception) when (exception is not OperationCanceledException || !token.IsCancellationRequested)
        {
            logger.LogError(exception, "{CleanupName} cleanup worker failed", options.Name);
            return 0;
        }
    }

    private async Task<int> DeleteInboxAsync(IInboxCleanupStore store, InboxOptions options, CancellationToken token)
    {
        var expiresBefore = timeProvider.GetUtcNow() - options.DuplicateDetectionWindow;
        return await store.DeleteExpiredAsync(expiresBefore, options.CleanupBatchSize, token);
    }

    private static async Task<int> DeleteOutboxAsync(IOutboxCleanupStore store, OutboxOptions options, CancellationToken token)
    {
        return await store.DeleteExpiredAsync(
            options.ProcessedMessageRetention, options.FailedMessageRetention,
            options.CleanupBatchSize, token);
    }

    private static async Task<int> DeleteSagasAsync(ISagaCleanupStore store, SagaOptions options, CancellationToken token)
    {
        return await store.DeleteFinalizedAsync(
            options.FinalizedSagaRetention, options.CleanupBatchSize, token);
    }
}