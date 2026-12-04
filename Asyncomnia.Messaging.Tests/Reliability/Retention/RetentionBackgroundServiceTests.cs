using Asyncomnia.Messaging.Inbox;
using Asyncomnia.Messaging.Outbox;
using Asyncomnia.Messaging.Retention;
using Asyncomnia.Messaging.Sagas;
using Asyncomnia.Messaging.Sagas.Persistence;
using Asyncomnia.Messaging.Tests.Reliability.TestDoubles;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;

namespace Asyncomnia.Messaging.Tests.Reliability.Retention;

public sealed class RetentionBackgroundServiceTests
{
    private static readonly TimeSpan TestTimeout = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task StartAsync_WhenCleanupIsDisabled_DoesNotResolveAnyStore()
    {
        var inbox = new InboxOptions();
        inbox.DisableCleanup();
        var outbox = new OutboxOptions();
        outbox.DisableCleanup();
        var saga = new SagaOptions { CleanupEnabled = false };
        var logger = new CapturingLogger<RetentionBackgroundService>();
        await using var provider = new ServiceCollection().BuildServiceProvider();
        using var worker = CreateWorker(provider, [inbox, outbox, saga], logger: logger);

        await worker.StartAsync(CancellationToken.None);
        await worker.ExecuteTask!.WaitAsync(TestTimeout);

        Assert.Equal(3, logger.Entries.Count);
        Assert.All(logger.Entries, entry =>
        {
            Assert.Equal(LogLevel.Information, entry.LogLevel);
            Assert.Contains("disabled", entry.Message);
        });
    }

    [Fact]
    public async Task StartAsync_WhenAnOptionsTypeIsRegisteredTwice_EvaluatesCleanupOnce()
    {
        var saga = new SagaOptions { CleanupEnabled = false };
        var logger = new CapturingLogger<RetentionBackgroundService>();
        await using var provider = new ServiceCollection().BuildServiceProvider();
        using var worker = CreateWorker(provider, [saga, saga], logger: logger);

        await worker.StartAsync(CancellationToken.None);
        await worker.ExecuteTask!.WaitAsync(TestTimeout);

        var entry = Assert.Single(logger.Entries);
        Assert.Equal("Saga cleanup worker is disabled", entry.Message);
    }

    [Fact]
    public async Task RunAsync_WhenFullBatchIsDeleted_ProcessesNextBatchInANewScope()
    {
        var options = new InboxOptions();
        options.ConfigureCleanup(TimeSpan.FromHours(1), 10);
        var secondBatchEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var resolutions = 0;
        var calls = 0;
        var store = new Mock<IInboxCleanupStore>();
        store.Setup(x => x.DeleteExpiredAsync(
                It.IsAny<DateTimeOffset>(), It.IsAny<int>(), It.IsAny<CancellationToken>()))
            .Returns(async (DateTimeOffset expiresBefore, int batchSize, CancellationToken token) =>
            {
                if (Interlocked.Increment(ref calls) == 1)
                {
                    return batchSize;
                }

                secondBatchEntered.SetResult();
                await Task.Delay(Timeout.InfiniteTimeSpan, token);
                return 0;
            });
        var services = new ServiceCollection();
        services.AddScoped<IInboxCleanupStore>(_ =>
        {
            Interlocked.Increment(ref resolutions);
            return store.Object;
        });
        await using var provider = services.BuildServiceProvider(validateScopes: true);
        using var worker = CreateWorker(provider, [options], new ManualTimeProvider());

        await worker.StartAsync(CancellationToken.None);
        try
        {
            await secondBatchEntered.Task.WaitAsync(TestTimeout);
            Assert.Equal(2, Volatile.Read(ref calls));
            Assert.Equal(2, Volatile.Read(ref resolutions));
        }
        finally
        {
            await StopAsync(worker);
        }

        Assert.True(worker.ExecuteTask!.IsCompletedSuccessfully);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RunAsync_AfterAPartialOrFailedBatch_WaitsBeforeRunningAgain(bool failsFirstBatch)
    {
        var options = new InboxOptions();
        var timeProvider = new ManualTimeProvider();
        var logger = new CapturingLogger<RetentionBackgroundService>();
        var failure = new InvalidOperationException("Database unavailable");
        var secondBatchEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        var store = new Mock<IInboxCleanupStore>();
        store.Setup(x => x.DeleteExpiredAsync(
                It.IsAny<DateTimeOffset>(), It.IsAny<int>(), It.IsAny<CancellationToken>()))
            .Returns((DateTimeOffset expiresBefore, int batchSize, CancellationToken token) =>
            {
                if (Interlocked.Increment(ref calls) == 1)
                {
                    return failsFirstBatch ? throw failure : Task.FromResult(batchSize - 1);
                }

                secondBatchEntered.SetResult();
                return Task.FromResult(0);
            });
        var services = new ServiceCollection();
        services.AddScoped<IInboxCleanupStore>(_ => store.Object);
        await using var provider = services.BuildServiceProvider(validateScopes: true);
        using var worker = CreateWorker(provider, [options], timeProvider, logger);

        await worker.StartAsync(CancellationToken.None);
        try
        {
            using var timeout = new CancellationTokenSource(TestTimeout);
            await timeProvider.WaitForTimerAsync(timeout.Token);
            Assert.Equal(1, Volatile.Read(ref calls));

            var errors = logger.Entries.Where(entry => entry.LogLevel == LogLevel.Error);
            if (failsFirstBatch)
            {
                Assert.Same(failure, Assert.Single(errors).Exception);
            }
            else
            {
                Assert.Empty(errors);
            }

            timeProvider.FireNextTimer();
            await secondBatchEntered.Task.WaitAsync(TestTimeout);
            Assert.Equal(2, Volatile.Read(ref calls));
        }
        finally
        {
            await StopAsync(worker);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RunAsync_PassesEachStoresConfiguredRetentionAndBatchSize(bool cleanupFailedOutboxMessages)
    {
        var interval = TimeSpan.FromHours(1);
        var utcNow = new DateTimeOffset(2026, 12, 4, 12, 0, 0, TimeSpan.Zero);
        var inbox = new InboxOptions { DuplicateDetectionWindow = TimeSpan.FromHours(3) };
        inbox.ConfigureCleanup(interval, 12);
        var outbox = new OutboxOptions();
        TimeSpan? failedRetention = cleanupFailedOutboxMessages ? TimeSpan.FromDays(9) : null;
        outbox.ConfigureCleanup(TimeSpan.FromDays(3), failedRetention, interval, 25);
        var saga = new SagaOptions
        {
            FinalizedSagaRetention = TimeSpan.FromDays(16),
            CleanupBatchSize = 40,
            CleanupInterval = interval
        };
        var inboxBatch = new TaskCompletionSource<(DateTimeOffset Cutoff, int BatchSize, CancellationToken Token)>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        var outboxBatch = new TaskCompletionSource<(TimeSpan Processed, TimeSpan? Failed, int BatchSize, CancellationToken Token)>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        var sagaBatch = new TaskCompletionSource<(TimeSpan Retention, int BatchSize, CancellationToken Token)>(
            TaskCreationOptions.RunContinuationsAsynchronously);

        var inboxStore = new Mock<IInboxCleanupStore>();
        inboxStore.Setup(x => x.DeleteExpiredAsync(
                It.IsAny<DateTimeOffset>(), It.IsAny<int>(), It.IsAny<CancellationToken>()))
            .Returns((DateTimeOffset cutoff, int batchSize, CancellationToken token) =>
            {
                inboxBatch.SetResult((cutoff, batchSize, token));
                return Task.FromResult(0);
            });
        var outboxStore = new Mock<IOutboxCleanupStore>();
        outboxStore.Setup(x => x.DeleteExpiredAsync(
                It.IsAny<TimeSpan>(), It.IsAny<TimeSpan?>(), It.IsAny<int>(), It.IsAny<CancellationToken>()))
            .Returns((TimeSpan processed, TimeSpan? failed, int batchSize, CancellationToken token) =>
            {
                outboxBatch.SetResult((processed, failed, batchSize, token));
                return Task.FromResult(0);
            });
        var sagaStore = new Mock<ISagaCleanupStore>();
        sagaStore.Setup(x => x.DeleteFinalizedAsync(
                It.IsAny<TimeSpan>(), It.IsAny<int>(), It.IsAny<CancellationToken>()))
            .Returns((TimeSpan retention, int batchSize, CancellationToken token) =>
            {
                sagaBatch.SetResult((retention, batchSize, token));
                return Task.FromResult(0);
            });
        var services = new ServiceCollection();
        services.AddScoped<IInboxCleanupStore>(_ => inboxStore.Object);
        services.AddScoped<IOutboxCleanupStore>(_ => outboxStore.Object);
        services.AddScoped<ISagaCleanupStore>(_ => sagaStore.Object);
        await using var provider = services.BuildServiceProvider(validateScopes: true);
        using var worker = CreateWorker(provider, [inbox, outbox, saga], new FixedTimeProvider(utcNow));

        await worker.StartAsync(CancellationToken.None);
        try
        {
            var inboxCall = await inboxBatch.Task.WaitAsync(TestTimeout);
            var outboxCall = await outboxBatch.Task.WaitAsync(TestTimeout);
            var sagaCall = await sagaBatch.Task.WaitAsync(TestTimeout);

            Assert.Equal((utcNow - TimeSpan.FromHours(3), 12), (inboxCall.Cutoff, inboxCall.BatchSize));
            Assert.Equal((TimeSpan.FromDays(3), failedRetention, 25),
                (outboxCall.Processed, outboxCall.Failed, outboxCall.BatchSize));
            Assert.Equal((TimeSpan.FromDays(16), 40), (sagaCall.Retention, sagaCall.BatchSize));
            Assert.True(inboxCall.Token.CanBeCanceled);
            Assert.Equal(inboxCall.Token, outboxCall.Token);
            Assert.Equal(inboxCall.Token, sagaCall.Token);
        }
        finally
        {
            await StopAsync(worker);
        }
    }

    [Fact]
    public async Task RunAsync_WhenStoreResolutionFails_CancelsOtherLoopsAndPropagatesFailure()
    {
        var inboxStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var outboxStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var inboxCanceled = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var outboxCanceled = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var failure = new InvalidOperationException("Cannot resolve saga cleanup store");
        var sagaResolutions = 0;

        var inboxStore = new Mock<IInboxCleanupStore>();
        inboxStore.Setup(x => x.DeleteExpiredAsync(
                It.IsAny<DateTimeOffset>(), It.IsAny<int>(), It.IsAny<CancellationToken>()))
            .Returns((DateTimeOffset cutoff, int batchSize, CancellationToken token) =>
                WaitForCancellationAsync(inboxStarted, inboxCanceled, token));
        var outboxStore = new Mock<IOutboxCleanupStore>();
        outboxStore.Setup(x => x.DeleteExpiredAsync(
                It.IsAny<TimeSpan>(), It.IsAny<TimeSpan?>(), It.IsAny<int>(), It.IsAny<CancellationToken>()))
            .Returns((TimeSpan processed, TimeSpan? failed, int batchSize, CancellationToken token) =>
                WaitForCancellationAsync(outboxStarted, outboxCanceled, token));
        var sagaStore = new Mock<ISagaCleanupStore>();
        sagaStore.Setup(x => x.DeleteFinalizedAsync(
                It.IsAny<TimeSpan>(), It.IsAny<int>(), It.IsAny<CancellationToken>()))
            .Returns(async (TimeSpan retention, int batchSize, CancellationToken token) =>
            {
                await Task.WhenAll(inboxStarted.Task, outboxStarted.Task).WaitAsync(token);
                return batchSize;
            });
        var services = new ServiceCollection();
        services.AddScoped<IInboxCleanupStore>(_ => inboxStore.Object);
        services.AddScoped<IOutboxCleanupStore>(_ => outboxStore.Object);
        services.AddScoped<ISagaCleanupStore>(_ =>
            Interlocked.Increment(ref sagaResolutions) == 1 ? sagaStore.Object : throw failure);
        await using var provider = services.BuildServiceProvider(validateScopes: true);
        using var worker = CreateWorker(provider, [new InboxOptions(), new OutboxOptions(), new SagaOptions()]);

        await worker.StartAsync(CancellationToken.None);
        try
        {
            var exception = await Assert.ThrowsAsync<InvalidOperationException>(() =>
                worker.ExecuteTask!.WaitAsync(TestTimeout));

            Assert.Same(failure, exception);
            Assert.Equal(2, Volatile.Read(ref sagaResolutions));
            Assert.True(await inboxCanceled.Task.WaitAsync(TestTimeout));
            Assert.True(await outboxCanceled.Task.WaitAsync(TestTimeout));
        }
        finally
        {
            await StopAsync(worker);
        }
    }

    private static RetentionBackgroundService CreateWorker(
        ServiceProvider provider,
        IEnumerable<IRetentionOptions> cleanups,
        TimeProvider? timeProvider = null,
        ILogger<RetentionBackgroundService>? logger = null)
    {
        return new RetentionBackgroundService(
            cleanups,
            provider.GetRequiredService<IServiceScopeFactory>(),
            timeProvider ?? TimeProvider.System,
            logger ?? NullLogger<RetentionBackgroundService>.Instance);
    }

    private static async Task<int> WaitForCancellationAsync(
        TaskCompletionSource started,
        TaskCompletionSource<bool> canceled,
        CancellationToken token)
    {
        started.SetResult();
        try
        {
            await Task.Delay(Timeout.InfiniteTimeSpan, token);
            return 0;
        }
        finally
        {
            canceled.SetResult(token.IsCancellationRequested);
        }
    }

    private static async Task StopAsync(RetentionBackgroundService worker)
    {
        using var timeout = new CancellationTokenSource(TestTimeout);
        await worker.StopAsync(timeout.Token);
    }
}
