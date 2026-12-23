using System.Text;
using Asyncomnia.Messaging.Outbox;
using Asyncomnia.Messaging.Outbox.Processing;
using Asyncomnia.Messaging.Tests.Reliability.TestDoubles;
using Asyncomnia.Messaging.Transport;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;

namespace Asyncomnia.Messaging.Tests.Reliability.Outbox.Processing;

public sealed class OutboxBatchProcessorTests
{
    [Fact]
    public async Task ProcessBatchAsync_WhenNoMessagesAreClaimed_ReturnsZero()
    {
        var options = new OutboxOptions();
        var store = new Mock<IOutboxStore>(MockBehavior.Strict);
        var transport = new Mock<IOutboundTransport>(MockBehavior.Strict);
        store
            .Setup(x => x.ClaimAsync(options.BatchSize, options.LeaseDuration, It.IsAny<CancellationToken>()))
            .ReturnsAsync(Array.Empty<ClaimedOutboxMessage>());
        var processor = CreateProcessor(store.Object, transport.Object, options);

        var processedCount = await processor.ProcessBatchAsync();

        Assert.Equal(0, processedCount);
        store.Verify(
            x => x.ClaimAsync(options.BatchSize, options.LeaseDuration, It.IsAny<CancellationToken>()),
            Times.Once);
        transport.VerifyNoOtherCalls();
    }

    [Fact]
    public async Task ProcessBatchAsync_WithValidMessage_DispatchesStoredContractAndJsonAndCompletesIt()
    {
        var options = new OutboxOptions();
        // Neither the contract nor the JSON shape belongs to any CLR type - the processor must not need one
        const string contractType = "events/removed-group/removed-event";
        const string messageJson = "{\"value\":\"event-value\",\"unknownField\":42}";
        var claimedMessage = CreateClaimedMessage(contractType: contractType, messageJson: messageJson);
        var store = new Mock<IOutboxStore>(MockBehavior.Strict);
        var transport = new Mock<IOutboundTransport>(MockBehavior.Strict);
        OutboundMessage? dispatchedMessage = null;
        CancellationToken dispatchedToken = default;
        using var cancellationTokenSource = new CancellationTokenSource();
        store
            .Setup(x => x.ClaimAsync(options.BatchSize, options.LeaseDuration, cancellationTokenSource.Token))
            .ReturnsAsync([claimedMessage]);
        transport
            .Setup(x => x.DispatchAsync(It.IsAny<OutboundMessage>(), cancellationTokenSource.Token))
            .Callback<OutboundMessage, CancellationToken>((message, token) =>
            {
                dispatchedMessage = message;
                dispatchedToken = token;
            })
            .Returns(Task.CompletedTask);
        store
            .Setup(x => x.CompleteAsync(
                claimedMessage.Message.MessageId,
                claimedMessage.LeaseId,
                cancellationTokenSource.Token))
            .ReturnsAsync(true);
        var processor = CreateProcessor(store.Object, transport.Object, options);

        var processedCount = await processor.ProcessBatchAsync(cancellationTokenSource.Token);

        Assert.Equal(1, processedCount);
        Assert.NotNull(dispatchedMessage);
        Assert.Equal(contractType, dispatchedMessage.ContractType);
        Assert.Equal(messageJson, Encoding.UTF8.GetString(dispatchedMessage.Body.Span));
        var dispatchedMetadata = dispatchedMessage.Metadata;
        Assert.Equal(claimedMessage.Message.MessageId, dispatchedMetadata.MessageId);
        Assert.Equal(claimedMessage.Message.CorrelationId, dispatchedMetadata.CorrelationId);
        Assert.Equal(claimedMessage.Message.CreatedAt, dispatchedMetadata.CreatedAt);
        Assert.Equal(claimedMessage.Message.Headers, dispatchedMetadata.Headers);
        Assert.Equal("acme", dispatchedMetadata.Headers["tenant-id"]);
        Assert.Equal(cancellationTokenSource.Token, dispatchedToken);
        store.Verify(
            x => x.CompleteAsync(
                claimedMessage.Message.MessageId,
                claimedMessage.LeaseId,
                cancellationTokenSource.Token),
            Times.Once);
    }

    [Fact]
    public async Task ProcessBatchAsync_WhenDispatchFailsBeforeFinalAttempt_SchedulesRetry()
    {
        var options = new OutboxOptions();
        options.ConfigureRetryPolicy(
            options.MaxAttempts,
            TimeSpan.FromSeconds(7));
        var claimedMessage = CreateClaimedMessage(attemptNumber: 2);
        var store = CreateStoreReturning(options, claimedMessage);
        var transport = new Mock<IOutboundTransport>(MockBehavior.Strict);
        transport
            .Setup(x => x.DispatchAsync(It.IsAny<OutboundMessage>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new InvalidOperationException("Transport failed"));
        store
            .Setup(x => x.ScheduleRetryAsync(
                claimedMessage.Message.MessageId,
                claimedMessage.LeaseId,
                "Transport failed",
                options.RetryDelay,
                It.IsAny<CancellationToken>()))
            .ReturnsAsync(true);
        var processor = CreateProcessor(store.Object, transport.Object, options);

        var processedCount = await processor.ProcessBatchAsync();

        Assert.Equal(1, processedCount);
        store.Verify(
            x => x.ScheduleRetryAsync(
                claimedMessage.Message.MessageId,
                claimedMessage.LeaseId,
                "Transport failed",
                options.RetryDelay,
                It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task ProcessBatchAsync_WhenDispatchFailsOnFinalAttempt_MarksMessageAsFailed()
    {
        var options = new OutboxOptions();
        options.ConfigureRetryPolicy(3, options.RetryDelay);
        var claimedMessage = CreateClaimedMessage(attemptNumber: options.MaxAttempts);
        var store = CreateStoreReturning(options, claimedMessage);
        var transport = new Mock<IOutboundTransport>(MockBehavior.Strict);
        transport
            .Setup(x => x.DispatchAsync(It.IsAny<OutboundMessage>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new InvalidOperationException("Transport failed"));
        store
            .Setup(x => x.FailAsync(
                claimedMessage.Message.MessageId,
                claimedMessage.LeaseId,
                "Transport failed",
                It.IsAny<CancellationToken>()))
            .ReturnsAsync(true);
        var processor = CreateProcessor(store.Object, transport.Object, options);

        await processor.ProcessBatchAsync();

        store.Verify(
            x => x.FailAsync(
                claimedMessage.Message.MessageId,
                claimedMessage.LeaseId,
                "Transport failed",
                It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task ProcessBatchAsync_WhenAttemptExceedsMaximum_FailsWithoutDispatching()
    {
        var options = new OutboxOptions();
        options.ConfigureRetryPolicy(3, options.RetryDelay);
        var claimedMessage = CreateClaimedMessage(attemptNumber: options.MaxAttempts + 1);
        var store = CreateStoreReturning(options, claimedMessage);
        var transport = new Mock<IOutboundTransport>(MockBehavior.Strict);
        store
            .Setup(x => x.FailAsync(
                claimedMessage.Message.MessageId,
                claimedMessage.LeaseId,
                It.Is<string>(error => error.Contains("Maximum number of attempts exceeded")),
                It.IsAny<CancellationToken>()))
            .ReturnsAsync(true);
        var processor = CreateProcessor(store.Object, transport.Object, options);

        await processor.ProcessBatchAsync();

        transport.VerifyNoOtherCalls();
        store.Verify(
            x => x.FailAsync(
                claimedMessage.Message.MessageId,
                claimedMessage.LeaseId,
                It.IsAny<string>(),
                It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task ProcessBatchAsync_WhenCancellationIsRequested_PropagatesCancellationWithoutChangingState()
    {
        var options = new OutboxOptions();
        var claimedMessage = CreateClaimedMessage();
        var store = new Mock<IOutboxStore>(MockBehavior.Strict);
        var transport = new Mock<IOutboundTransport>(MockBehavior.Strict);
        using var cancellationTokenSource = new CancellationTokenSource();
        cancellationTokenSource.Cancel();
        store
            .Setup(x => x.ClaimAsync(options.BatchSize, options.LeaseDuration, cancellationTokenSource.Token))
            .ReturnsAsync([claimedMessage]);
        transport
            .Setup(x => x.DispatchAsync(It.IsAny<OutboundMessage>(), cancellationTokenSource.Token))
            .ThrowsAsync(new OperationCanceledException(cancellationTokenSource.Token));
        var processor = CreateProcessor(store.Object, transport.Object, options);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => processor.ProcessBatchAsync(cancellationTokenSource.Token));

        store.Verify(
            x => x.ClaimAsync(options.BatchSize, options.LeaseDuration, cancellationTokenSource.Token),
            Times.Once);
        store.VerifyNoOtherCalls();
    }

    [Fact]
    public async Task ProcessBatchAsync_WhenCompletionLosesLease_LogsWarningWithoutSchedulingRetry()
    {
        var options = new OutboxOptions();
        var claimedMessage = CreateClaimedMessage();
        var store = CreateStoreReturning(options, claimedMessage);
        var transport = new Mock<IOutboundTransport>(MockBehavior.Strict);
        var logger = new CapturingLogger<OutboxBatchProcessor>();
        transport
            .Setup(x => x.DispatchAsync(It.IsAny<OutboundMessage>(), It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);
        store
            .Setup(x => x.CompleteAsync(
                claimedMessage.Message.MessageId,
                claimedMessage.LeaseId,
                It.IsAny<CancellationToken>()))
            .ReturnsAsync(false);
        var processor = CreateProcessor(store.Object, transport.Object, options, logger);

        await processor.ProcessBatchAsync();

        var entry = Assert.Single(logger.Entries);
        Assert.Equal(LogLevel.Warning, entry.LogLevel);
        Assert.Contains(claimedMessage.Message.MessageId.ToString(), entry.Message);
        Assert.Contains(claimedMessage.LeaseId.ToString(), entry.Message);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public async Task ProcessBatchAsync_WhenCompletionThrowsAfterDispatch_LogsWarningWithoutSchedulingRetryOrFailing(int attemptNumber)
    {
        var options = new OutboxOptions();
        options.ConfigureRetryPolicy(3, options.RetryDelay);
        var claimedMessage = CreateClaimedMessage(attemptNumber: attemptNumber);
        var store = CreateStoreReturning(options, claimedMessage);
        var transport = new Mock<IOutboundTransport>(MockBehavior.Strict);
        var logger = new CapturingLogger<OutboxBatchProcessor>();
        var completionException = new InvalidOperationException("Database unavailable");
        transport
            .Setup(x => x.DispatchAsync(It.IsAny<OutboundMessage>(), It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);
        store
            .Setup(x => x.CompleteAsync(
                claimedMessage.Message.MessageId,
                claimedMessage.LeaseId,
                It.IsAny<CancellationToken>()))
            .ThrowsAsync(completionException);
        var processor = CreateProcessor(store.Object, transport.Object, options, logger);

        var processedCount = await processor.ProcessBatchAsync();

        Assert.Equal(1, processedCount);
        store.Verify(
            x => x.ScheduleRetryAsync(It.IsAny<Guid>(), It.IsAny<Guid>(), It.IsAny<string>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()),
            Times.Never);
        store.Verify(
            x => x.FailAsync(It.IsAny<Guid>(), It.IsAny<Guid>(), It.IsAny<string>(), It.IsAny<CancellationToken>()),
            Times.Never);
        var entry = Assert.Single(logger.Entries);
        Assert.Equal(LogLevel.Warning, entry.LogLevel);
        Assert.Same(completionException, entry.Exception);
        Assert.Contains(claimedMessage.Message.MessageId.ToString(), entry.Message);
        Assert.Contains(claimedMessage.LeaseId.ToString(), entry.Message);
    }

    [Fact]
    public async Task ProcessBatchAsync_WhenCompletionThrows_ProcessesRemainingMessagesInBatch()
    {
        var options = new OutboxOptions();
        var firstMessage = CreateClaimedMessage();
        var secondMessage = CreateClaimedMessage();
        var store = new Mock<IOutboxStore>(MockBehavior.Strict);
        var transport = new Mock<IOutboundTransport>(MockBehavior.Strict);
        var dispatchedMessageIds = new List<Guid>();
        store
            .Setup(x => x.ClaimAsync(options.BatchSize, options.LeaseDuration, It.IsAny<CancellationToken>()))
            .ReturnsAsync([firstMessage, secondMessage]);
        transport
            .Setup(x => x.DispatchAsync(It.IsAny<OutboundMessage>(), It.IsAny<CancellationToken>()))
            .Callback<OutboundMessage, CancellationToken>((message, _) => dispatchedMessageIds.Add(message.Metadata.MessageId))
            .Returns(Task.CompletedTask);
        store
            .Setup(x => x.CompleteAsync(firstMessage.Message.MessageId, firstMessage.LeaseId, It.IsAny<CancellationToken>()))
            .ThrowsAsync(new InvalidOperationException("Database unavailable"));
        store
            .Setup(x => x.CompleteAsync(secondMessage.Message.MessageId, secondMessage.LeaseId, It.IsAny<CancellationToken>()))
            .ReturnsAsync(true);
        var processor = CreateProcessor(store.Object, transport.Object, options);

        var processedCount = await processor.ProcessBatchAsync();

        Assert.Equal(2, processedCount);
        Assert.Equal(new[] { firstMessage.Message.MessageId, secondMessage.Message.MessageId }, dispatchedMessageIds);
        store.Verify(
            x => x.CompleteAsync(secondMessage.Message.MessageId, secondMessage.LeaseId, It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task ProcessBatchAsync_WhenCancelledDuringCompletion_PropagatesCancellationWithoutChangingState()
    {
        var options = new OutboxOptions();
        var claimedMessage = CreateClaimedMessage();
        var store = new Mock<IOutboxStore>(MockBehavior.Strict);
        var transport = new Mock<IOutboundTransport>(MockBehavior.Strict);
        using var cancellationTokenSource = new CancellationTokenSource();
        var token = cancellationTokenSource.Token;
        store
            .Setup(x => x.ClaimAsync(options.BatchSize, options.LeaseDuration, token))
            .ReturnsAsync([claimedMessage]);
        transport
            .Setup(x => x.DispatchAsync(It.IsAny<OutboundMessage>(), token))
            .Callback(() => cancellationTokenSource.Cancel())
            .Returns(Task.CompletedTask);
        store
            .Setup(x => x.CompleteAsync(claimedMessage.Message.MessageId, claimedMessage.LeaseId, token))
            .ThrowsAsync(new OperationCanceledException(token));
        var processor = CreateProcessor(store.Object, transport.Object, options);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => processor.ProcessBatchAsync(token));

        store.Verify(
            x => x.ScheduleRetryAsync(It.IsAny<Guid>(), It.IsAny<Guid>(), It.IsAny<string>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()),
            Times.Never);
        store.Verify(
            x => x.FailAsync(It.IsAny<Guid>(), It.IsAny<Guid>(), It.IsAny<string>(), It.IsAny<CancellationToken>()),
            Times.Never);
    }

    private static Mock<IOutboxStore> CreateStoreReturning(OutboxOptions options, ClaimedOutboxMessage claimedMessage)
    {
        var store = new Mock<IOutboxStore>(MockBehavior.Strict);
        store
            .Setup(x => x.ClaimAsync(options.BatchSize, options.LeaseDuration, It.IsAny<CancellationToken>()))
            .ReturnsAsync([claimedMessage]);

        return store;
    }

    private static OutboxBatchProcessor CreateProcessor(IOutboxStore store, IOutboundTransport transport, OutboxOptions options, ILogger<OutboxBatchProcessor>? logger = null)
    {
        return new OutboxBatchProcessor(
            store,
            transport,
            Options.Create(options),
            logger ?? NullLogger<OutboxBatchProcessor>.Instance);
    }

    private static ClaimedOutboxMessage CreateClaimedMessage(int attemptNumber = 1, string? contractType = null, string messageJson = "{\"value\":\"event-value\"}")
    {
        var outboxMessage = new OutboxMessage(
            Guid.NewGuid(),
            contractType ?? "events/reliability/test-outbox-event",
            messageJson,
            Guid.NewGuid(),
            new DateTimeOffset(2026, 11, 5, 12, 0, 0, TimeSpan.Zero))
        {
            Headers = new Dictionary<string, string> { ["tenant-id"] = "acme" }
        };

        return new ClaimedOutboxMessage(
            outboxMessage,
            Guid.NewGuid(),
            attemptNumber,
            DateTimeOffset.UtcNow.AddMinutes(1));
    }
}
