using Asyncomnia.Messaging.Handlers;
using Asyncomnia.Messaging.RabbitMQ;
using Asyncomnia.Messaging.RabbitMQ.Consumer;
using Asyncomnia.Messaging.RabbitMQ.Consumer.DeadLettering;
using Asyncomnia.Messaging.RabbitMQ.Consumer.Retry;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using RabbitMQ.Client;

namespace Asyncomnia.Messaging.RabbitMQ.Tests.Consumer.DeadLettering;

public sealed class RabbitMqConsumeErrorStrategyTests
{
    [Fact]
    public async Task HandleErrorAsync_WhenRetryIsScheduled_ReturnsAckWithoutDeadLettering()
    {
        var context = CreateContext();
        var deadLetterPublisher = new Mock<IRabbitMqDeadLetterPublisher>(MockBehavior.Strict);
        var delayedRetryPublisher = new Mock<IRabbitMqDelayedRetryPublisher>(MockBehavior.Strict);
        delayedRetryPublisher
            .Setup(x => x.TryPublishAsync(context, CancellationToken.None))
            .ReturnsAsync(true);
        var strategy = CreateStrategy(deadLetterPublisher, delayedRetryPublisher, true);

        var response = await strategy.HandleErrorAsync(
            context,
            new InvalidOperationException("handler failed"));

        Assert.Equal(AckResponse.Ack, response);
        delayedRetryPublisher.VerifyAll();
        deadLetterPublisher.VerifyNoOtherCalls();
    }

    [Fact]
    public async Task HandleErrorAsync_WhenRetryPublishFails_ReturnsNackWithRequeueWithoutDeadLettering()
    {
        var context = CreateContext();
        var deadLetterPublisher = new Mock<IRabbitMqDeadLetterPublisher>(MockBehavior.Strict);
        var delayedRetryPublisher = new Mock<IRabbitMqDelayedRetryPublisher>(MockBehavior.Strict);
        delayedRetryPublisher
            .Setup(x => x.TryPublishAsync(context, CancellationToken.None))
            .ThrowsAsync(new InvalidOperationException("broker unavailable"));
        var strategy = CreateStrategy(deadLetterPublisher, delayedRetryPublisher, true);

        var response = await strategy.HandleErrorAsync(
            context,
            new InvalidOperationException("handler failed"));

        Assert.Equal(AckResponse.NackWithRequeue, response);
        delayedRetryPublisher.VerifyAll();
        deadLetterPublisher.VerifyNoOtherCalls();
    }

    [Fact]
    public async Task HandleErrorAsync_WhenRetryIsNotScheduledAndDeadLetterPublishSucceeds_ReturnsAck()
    {
        var context = CreateContext();
        var deadLetterPublisher = new Mock<IRabbitMqDeadLetterPublisher>(MockBehavior.Strict);
        var delayedRetryPublisher = new Mock<IRabbitMqDelayedRetryPublisher>(MockBehavior.Strict);
        delayedRetryPublisher
            .Setup(x => x.TryPublishAsync(context, CancellationToken.None))
            .ReturnsAsync(false);
        deadLetterPublisher
            .Setup(x => x.PublishAsync(context, DeadLetterReason.ProcessingFailed, It.IsAny<Exception?>(), CancellationToken.None))
            .Returns(Task.CompletedTask);
        var strategy = CreateStrategy(deadLetterPublisher, delayedRetryPublisher, true);

        var response = await strategy.HandleErrorAsync(
            context,
            new InvalidOperationException("handler failed"));

        Assert.Equal(AckResponse.Ack, response);
        delayedRetryPublisher.VerifyAll();
        deadLetterPublisher.VerifyAll();
    }

    [Fact]
    public async Task HandleErrorAsync_WhenDeadLetteringIsDisabled_ReturnsNackWithoutRequeue()
    {
        var context = CreateContext();
        var deadLetterPublisher = new Mock<IRabbitMqDeadLetterPublisher>(MockBehavior.Strict);
        var delayedRetryPublisher = new Mock<IRabbitMqDelayedRetryPublisher>(MockBehavior.Strict);
        delayedRetryPublisher
            .Setup(x => x.TryPublishAsync(context, CancellationToken.None))
            .ReturnsAsync(false);
        var strategy = CreateStrategy(deadLetterPublisher, delayedRetryPublisher, false);

        var response = await strategy.HandleErrorAsync(
            context,
            new InvalidOperationException("handler failed"));

        Assert.Equal(AckResponse.NackWithoutRequeue, response);
        delayedRetryPublisher.VerifyAll();
        deadLetterPublisher.VerifyNoOtherCalls();
    }

    [Fact]
    public async Task HandleErrorAsync_WhenDeadLetterPublishFails_ReturnsNackWithRequeue()
    {
        var context = CreateContext();
        var deadLetterPublisher = new Mock<IRabbitMqDeadLetterPublisher>(MockBehavior.Strict);
        var delayedRetryPublisher = new Mock<IRabbitMqDelayedRetryPublisher>(MockBehavior.Strict);
        delayedRetryPublisher
            .Setup(x => x.TryPublishAsync(context, CancellationToken.None))
            .ReturnsAsync(false);
        deadLetterPublisher
            .Setup(x => x.PublishAsync(context, DeadLetterReason.ProcessingFailed, It.IsAny<Exception?>(), CancellationToken.None))
            .ThrowsAsync(new InvalidOperationException("broker unavailable"));
        var strategy = CreateStrategy(deadLetterPublisher, delayedRetryPublisher, true);

        var response = await strategy.HandleErrorAsync(
            context,
            new InvalidOperationException("handler failed"));

        Assert.Equal(AckResponse.NackWithRequeue, response);
        delayedRetryPublisher.VerifyAll();
        deadLetterPublisher.VerifyAll();
    }

    [Fact]
    public async Task HandleErrorAsync_WhenDeadLetterPublishIsCancelled_ReturnsNackWithRequeue()
    {
        var context = CreateContext();
        using var cancellationTokenSource = new CancellationTokenSource();
        cancellationTokenSource.Cancel();
        var deadLetterPublisher = new Mock<IRabbitMqDeadLetterPublisher>(MockBehavior.Strict);
        var delayedRetryPublisher = new Mock<IRabbitMqDelayedRetryPublisher>(MockBehavior.Strict);
        delayedRetryPublisher
            .Setup(x => x.TryPublishAsync(context, cancellationTokenSource.Token))
            .ReturnsAsync(false);
        deadLetterPublisher
            .Setup(x => x.PublishAsync(context, DeadLetterReason.ProcessingFailed, It.IsAny<Exception?>(), cancellationTokenSource.Token))
            .ThrowsAsync(new OperationCanceledException(cancellationTokenSource.Token));
        var strategy = CreateStrategy(deadLetterPublisher, delayedRetryPublisher, true);

        var response = await strategy.HandleErrorAsync(
            context,
            new InvalidOperationException("handler failed"),
            cancellationTokenSource.Token);

        Assert.Equal(AckResponse.NackWithRequeue, response);
        delayedRetryPublisher.VerifyAll();
        deadLetterPublisher.VerifyAll();
    }

    [Fact]
    public async Task HandleErrorAsync_WhenRetryIsNotScheduled_DeadLettersWithProcessingFailedReasonAndOriginalException()
    {
        var context = CreateContext();
        var exception = new InvalidOperationException("handler failed");
        var deadLetterPublisher = new Mock<IRabbitMqDeadLetterPublisher>(MockBehavior.Strict);
        var delayedRetryPublisher = new Mock<IRabbitMqDelayedRetryPublisher>(MockBehavior.Strict);
        delayedRetryPublisher
            .Setup(x => x.TryPublishAsync(context, CancellationToken.None))
            .ReturnsAsync(false);
        deadLetterPublisher
            .Setup(x => x.PublishAsync(context, DeadLetterReason.ProcessingFailed, exception, CancellationToken.None))
            .Returns(Task.CompletedTask);
        var strategy = CreateStrategy(deadLetterPublisher, delayedRetryPublisher, true);

        var response = await strategy.HandleErrorAsync(context, exception);

        Assert.Equal(AckResponse.Ack, response);
        deadLetterPublisher.VerifyAll();
    }

    [Fact]
    public async Task HandleErrorAsync_WhenExceptionIsPermanent_SkipsBrokerRetryAndDeadLetters()
    {
        var context = CreateContext();
        var exception = new PermanentMessageException("validation failed");
        var deadLetterPublisher = new Mock<IRabbitMqDeadLetterPublisher>(MockBehavior.Strict);
        var delayedRetryPublisher = new Mock<IRabbitMqDelayedRetryPublisher>(MockBehavior.Strict);
        deadLetterPublisher
            .Setup(x => x.PublishAsync(context, DeadLetterReason.ProcessingFailed, exception, CancellationToken.None))
            .Returns(Task.CompletedTask);
        var strategy = CreateStrategy(deadLetterPublisher, delayedRetryPublisher, true);

        var response = await strategy.HandleErrorAsync(context, exception);

        Assert.Equal(AckResponse.Ack, response);
        deadLetterPublisher.VerifyAll();
        delayedRetryPublisher.VerifyNoOtherCalls();
    }

    [Fact]
    public async Task HandleErrorAsync_WhenExceptionIsPermanentAndDeadLetteringIsDisabled_ReturnsNackWithoutRequeue()
    {
        var context = CreateContext();
        var deadLetterPublisher = new Mock<IRabbitMqDeadLetterPublisher>(MockBehavior.Strict);
        var delayedRetryPublisher = new Mock<IRabbitMqDelayedRetryPublisher>(MockBehavior.Strict);
        var strategy = CreateStrategy(deadLetterPublisher, delayedRetryPublisher, false);

        var response = await strategy.HandleErrorAsync(
            context,
            new PermanentMessageException("validation failed"));

        Assert.Equal(AckResponse.NackWithoutRequeue, response);
        deadLetterPublisher.VerifyNoOtherCalls();
        delayedRetryPublisher.VerifyNoOtherCalls();
    }

    [Fact]
    public async Task HandleErrorAsync_WhenContextIsNull_Throws()
    {
        var strategy = CreateStrategy(
            new Mock<IRabbitMqDeadLetterPublisher>(MockBehavior.Strict),
            new Mock<IRabbitMqDelayedRetryPublisher>(MockBehavior.Strict),
            true);

        await Assert.ThrowsAsync<ArgumentNullException>(async () =>
            await strategy.HandleErrorAsync(
                null!,
                new InvalidOperationException("handler failed")));
    }

    [Fact]
    public async Task HandleErrorAsync_WhenExceptionIsNull_Throws()
    {
        var strategy = CreateStrategy(
            new Mock<IRabbitMqDeadLetterPublisher>(MockBehavior.Strict),
            new Mock<IRabbitMqDelayedRetryPublisher>(MockBehavior.Strict),
            true);

        await Assert.ThrowsAsync<ArgumentNullException>(async () =>
            await strategy.HandleErrorAsync(CreateContext(), null!));
    }

    [Theory]
    [InlineData(DeadLetterReason.MissingContractType)]
    [InlineData(DeadLetterReason.UnknownContract)]
    [InlineData(DeadLetterReason.NotConfiguredForSubscription)]
    public async Task DeadLetterAsync_WhenPublishSucceeds_ReturnsAckWithoutBrokerRetry(string reason)
    {
        var context = CreateContext();
        var deadLetterPublisher = new Mock<IRabbitMqDeadLetterPublisher>(MockBehavior.Strict);
        var delayedRetryPublisher = new Mock<IRabbitMqDelayedRetryPublisher>(MockBehavior.Strict);
        deadLetterPublisher
            .Setup(x => x.PublishAsync(context, reason, null, CancellationToken.None))
            .Returns(Task.CompletedTask);
        var strategy = CreateStrategy(deadLetterPublisher, delayedRetryPublisher, true);

        var response = await strategy.DeadLetterAsync(context, reason, exception: null);

        Assert.Equal(AckResponse.Ack, response);
        deadLetterPublisher.VerifyAll();
        delayedRetryPublisher.VerifyNoOtherCalls();
    }

    [Fact]
    public async Task DeadLetterAsync_PassesExceptionToPublisher()
    {
        var context = CreateContext();
        var exception = new FormatException("invalid json");
        var deadLetterPublisher = new Mock<IRabbitMqDeadLetterPublisher>(MockBehavior.Strict);
        deadLetterPublisher
            .Setup(x => x.PublishAsync(context, DeadLetterReason.InvalidMessage, exception, CancellationToken.None))
            .Returns(Task.CompletedTask);
        var strategy = CreateStrategy(deadLetterPublisher, new Mock<IRabbitMqDelayedRetryPublisher>(MockBehavior.Strict), true);

        var response = await strategy.DeadLetterAsync(context, DeadLetterReason.InvalidMessage, exception);

        Assert.Equal(AckResponse.Ack, response);
        deadLetterPublisher.VerifyAll();
    }

    [Fact]
    public async Task DeadLetterAsync_WhenDeadLetteringIsDisabled_ReturnsNackWithoutRequeue()
    {
        var deadLetterPublisher = new Mock<IRabbitMqDeadLetterPublisher>(MockBehavior.Strict);
        var strategy = CreateStrategy(deadLetterPublisher, new Mock<IRabbitMqDelayedRetryPublisher>(MockBehavior.Strict), false);

        var response = await strategy.DeadLetterAsync(CreateContext(), DeadLetterReason.UnknownContract, exception: null);

        Assert.Equal(AckResponse.NackWithoutRequeue, response);
        deadLetterPublisher.VerifyNoOtherCalls();
    }

    [Fact]
    public async Task DeadLetterAsync_WhenPublishFails_ReturnsNackWithRequeue()
    {
        var context = CreateContext();
        var deadLetterPublisher = new Mock<IRabbitMqDeadLetterPublisher>(MockBehavior.Strict);
        deadLetterPublisher
            .Setup(x => x.PublishAsync(context, DeadLetterReason.UnknownContract, null, CancellationToken.None))
            .ThrowsAsync(new InvalidOperationException("broker unavailable"));
        var strategy = CreateStrategy(deadLetterPublisher, new Mock<IRabbitMqDelayedRetryPublisher>(MockBehavior.Strict), true);

        var response = await strategy.DeadLetterAsync(context, DeadLetterReason.UnknownContract, exception: null);

        Assert.Equal(AckResponse.NackWithRequeue, response);
        deadLetterPublisher.VerifyAll();
    }

    [Fact]
    public async Task DeadLetterAsync_WhenPublishIsCancelled_ReturnsNackWithRequeue()
    {
        var context = CreateContext();
        using var cancellationTokenSource = new CancellationTokenSource();
        cancellationTokenSource.Cancel();
        var deadLetterPublisher = new Mock<IRabbitMqDeadLetterPublisher>(MockBehavior.Strict);
        deadLetterPublisher
            .Setup(x => x.PublishAsync(context, DeadLetterReason.UnknownContract, null, cancellationTokenSource.Token))
            .ThrowsAsync(new OperationCanceledException(cancellationTokenSource.Token));
        var strategy = CreateStrategy(deadLetterPublisher, new Mock<IRabbitMqDelayedRetryPublisher>(MockBehavior.Strict), true);

        var response = await strategy.DeadLetterAsync(
            context,
            DeadLetterReason.UnknownContract,
            exception: null,
            cancellationTokenSource.Token);

        Assert.Equal(AckResponse.NackWithRequeue, response);
        deadLetterPublisher.VerifyAll();
    }

    private static RabbitMqConsumeErrorStrategy CreateStrategy(
        Mock<IRabbitMqDeadLetterPublisher> deadLetterPublisher,
        Mock<IRabbitMqDelayedRetryPublisher> delayedRetryPublisher,
        bool deadLetteringEnabled)
    {
        return new RabbitMqConsumeErrorStrategy(
            deadLetterPublisher.Object,
            delayedRetryPublisher.Object,
            Options.Create(new RabbitMqConsumerOptions
            {
                DeadLetteringEnabled = deadLetteringEnabled
            }),
            NullLogger<RabbitMqConsumeErrorStrategy>.Instance);
    }

    private static RabbitMqConsumeContext CreateContext()
    {
        return new RabbitMqConsumeContext(
            "events/clients/subscription/billing-service",
            "events/clients",
            "client-created-event",
            new BasicProperties
            {
                MessageId = Guid.NewGuid().ToString("D")
            },
            new byte[] { 1, 2, 3 });
    }
}
