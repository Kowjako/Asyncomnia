using Asyncomnia.Messaging.RabbitMQ.Consumer;
using Asyncomnia.Messaging.RabbitMQ.Consumer.DeadLettering;
using Asyncomnia.Messaging.RabbitMQ.Infrastructure.Amqp.Publishing;
using Moq;
using RabbitMQ.Client;

namespace Asyncomnia.Messaging.RabbitMQ.Tests.Consumer.DeadLettering;

public sealed class RabbitMqDeadLetterPublisherTests
{
    private static readonly DateTimeOffset FailedAt = new(2026, 12, 23, 15, 30, 45, 123, TimeSpan.Zero);

    [Fact]
    public async Task PublishAsync_PublishesOriginalMessageWithoutExpiration()
    {
        var brokerPublisher = new Mock<IRabbitMqPublisher>(MockBehavior.Strict);
        var publisher = CreatePublisher(brokerPublisher);
        var messageId = Guid.NewGuid().ToString("D");
        ReadOnlyMemory<byte> body = new byte[] { 1, 2, 3 };
        var properties = new BasicProperties
        {
            MessageId = messageId,
            Type = "clients.client-created",
            Expiration = "300000"
        };
        var context = CreateContext(body, properties);
        brokerPublisher
            .Setup(x => x.PublishAsync(
                "asyncomnia/deadletter",
                "deadletter/events/clients/subscription/billing-service",
                true,
                It.Is<BasicProperties>(publishedProperties =>
                    publishedProperties.MessageId == messageId &&
                    publishedProperties.Type == "clients.client-created" &&
                    publishedProperties.Expiration == null),
                It.Is<ReadOnlyMemory<byte>>(publishedBody => publishedBody.Equals(body)),
                CancellationToken.None))
            .Returns(Task.CompletedTask);

        await publisher.PublishAsync(context, DeadLetterReason.ProcessingFailed, new InvalidOperationException("failed"));

        Assert.Equal("300000", context.Properties.Expiration);
        brokerPublisher.VerifyAll();
    }

    [Fact]
    public async Task PublishAsync_WithException_AddsReasonFailedAtAndExceptionHeaders()
    {
        var brokerPublisher = new Mock<IRabbitMqPublisher>(MockBehavior.Strict);
        var headers = CaptureHeaders(brokerPublisher);
        var publisher = CreatePublisher(brokerPublisher);
        var exception = CreateThrownException("handler failed");

        await publisher.PublishAsync(
            CreateContext(new byte[] { 1 }, new BasicProperties()),
            DeadLetterReason.ProcessingFailed,
            exception);

        var published = headers();
        Assert.Equal(DeadLetterReason.ProcessingFailed, published[RabbitMqDeadLetterPublisher.ReasonHeader]);
        Assert.Equal(FailedAt.ToString("O"), published[RabbitMqDeadLetterPublisher.FailedAtHeader]);
        Assert.Equal(typeof(InvalidOperationException).FullName, published[RabbitMqDeadLetterPublisher.ExceptionTypeHeader]);
        Assert.Equal("handler failed", published[RabbitMqDeadLetterPublisher.ExceptionMessageHeader]);
        Assert.Equal(exception.ToString(), published[RabbitMqDeadLetterPublisher.ExceptionStackTraceHeader]);
    }

    [Fact]
    public async Task PublishAsync_WithoutException_AddsOnlyReasonAndFailedAtHeaders()
    {
        var brokerPublisher = new Mock<IRabbitMqPublisher>(MockBehavior.Strict);
        var headers = CaptureHeaders(brokerPublisher);
        var publisher = CreatePublisher(brokerPublisher);

        await publisher.PublishAsync(
            CreateContext(new byte[] { 1 }, new BasicProperties()),
            DeadLetterReason.UnknownContract,
            exception: null);

        var published = headers();
        Assert.Equal(2, published.Count);
        Assert.Equal(DeadLetterReason.UnknownContract, published[RabbitMqDeadLetterPublisher.ReasonHeader]);
        Assert.Equal(FailedAt.ToString("O"), published[RabbitMqDeadLetterPublisher.FailedAtHeader]);
    }

    [Fact]
    public async Task PublishAsync_PreservesExistingHeadersIncludingBrokerRetryCount()
    {
        var brokerPublisher = new Mock<IRabbitMqPublisher>(MockBehavior.Strict);
        var headers = CaptureHeaders(brokerPublisher);
        var publisher = CreatePublisher(brokerPublisher);
        var properties = new BasicProperties
        {
            Headers = new Dictionary<string, object?>
            {
                ["existing-header"] = "existing-value",
                ["x-asyncomnia-broker-retry"] = 3
            }
        };

        await publisher.PublishAsync(
            CreateContext(new byte[] { 1 }, properties),
            DeadLetterReason.ProcessingFailed,
            new InvalidOperationException("failed"));

        var published = headers();
        Assert.Equal("existing-value", published["existing-header"]);
        Assert.Equal(3, published["x-asyncomnia-broker-retry"]);
        Assert.False(properties.Headers!.ContainsKey(RabbitMqDeadLetterPublisher.ReasonHeader));
    }

    [Fact]
    public async Task PublishAsync_WhenMessageWasDeadLetteredBefore_ReplacesPreviousFailureDetails()
    {
        var brokerPublisher = new Mock<IRabbitMqPublisher>(MockBehavior.Strict);
        var headers = CaptureHeaders(brokerPublisher);
        var publisher = CreatePublisher(brokerPublisher);
        var properties = new BasicProperties
        {
            Headers = new Dictionary<string, object?>
            {
                [RabbitMqDeadLetterPublisher.ReasonHeader] = DeadLetterReason.ProcessingFailed,
                [RabbitMqDeadLetterPublisher.FailedAtHeader] = "2020-01-01T00:00:00.0000000+00:00",
                [RabbitMqDeadLetterPublisher.ExceptionTypeHeader] = "Old.Exception",
                [RabbitMqDeadLetterPublisher.ExceptionMessageHeader] = "old message",
                [RabbitMqDeadLetterPublisher.ExceptionStackTraceHeader] = "old stack trace"
            }
        };

        await publisher.PublishAsync(
            CreateContext(new byte[] { 1 }, properties),
            DeadLetterReason.NotConfiguredForSubscription,
            exception: null);

        var published = headers();
        Assert.Equal(DeadLetterReason.NotConfiguredForSubscription, published[RabbitMqDeadLetterPublisher.ReasonHeader]);
        Assert.Equal(FailedAt.ToString("O"), published[RabbitMqDeadLetterPublisher.FailedAtHeader]);
        Assert.False(published.ContainsKey(RabbitMqDeadLetterPublisher.ExceptionTypeHeader));
        Assert.False(published.ContainsKey(RabbitMqDeadLetterPublisher.ExceptionMessageHeader));
        Assert.False(published.ContainsKey(RabbitMqDeadLetterPublisher.ExceptionStackTraceHeader));
    }

    [Fact]
    public async Task PublishAsync_TruncatesLongExceptionMessageAndStackTrace()
    {
        var brokerPublisher = new Mock<IRabbitMqPublisher>(MockBehavior.Strict);
        var headers = CaptureHeaders(brokerPublisher);
        var publisher = CreatePublisher(brokerPublisher);
        var message = new string('x', 5000);
        var exception = new InvalidOperationException(message);

        await publisher.PublishAsync(
            CreateContext(new byte[] { 1 }, new BasicProperties()),
            DeadLetterReason.ProcessingFailed,
            exception);

        var published = headers();
        Assert.Equal(message[..1000], published[RabbitMqDeadLetterPublisher.ExceptionMessageHeader]);
        Assert.Equal(exception.ToString()[..4000], published[RabbitMqDeadLetterPublisher.ExceptionStackTraceHeader]);
    }

    [Fact]
    public async Task PublishAsync_WhenCancellationIsAlreadyRequested_DoesNotPublish()
    {
        var brokerPublisher = new Mock<IRabbitMqPublisher>(MockBehavior.Strict);
        var publisher = CreatePublisher(brokerPublisher);
        var context = CreateContext(new byte[] { 1 }, new BasicProperties());
        using var cancellationTokenSource = new CancellationTokenSource();
        cancellationTokenSource.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => publisher.PublishAsync(context, DeadLetterReason.ProcessingFailed, null, cancellationTokenSource.Token));

        brokerPublisher.VerifyNoOtherCalls();
    }

    [Fact]
    public async Task PublishAsync_WhenContextIsNull_Throws()
    {
        var brokerPublisher = new Mock<IRabbitMqPublisher>(MockBehavior.Strict);
        var publisher = CreatePublisher(brokerPublisher);

        await Assert.ThrowsAsync<ArgumentNullException>(
            () => publisher.PublishAsync(null!, DeadLetterReason.ProcessingFailed, null));

        brokerPublisher.VerifyNoOtherCalls();
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    public async Task PublishAsync_WhenReasonIsMissing_Throws(string? reason)
    {
        var brokerPublisher = new Mock<IRabbitMqPublisher>(MockBehavior.Strict);
        var publisher = CreatePublisher(brokerPublisher);

        await Assert.ThrowsAnyAsync<ArgumentException>(
            () => publisher.PublishAsync(CreateContext(new byte[] { 1 }, new BasicProperties()), reason!, null));

        brokerPublisher.VerifyNoOtherCalls();
    }

    private static RabbitMqDeadLetterPublisher CreatePublisher(Mock<IRabbitMqPublisher> brokerPublisher)
    {
        return new RabbitMqDeadLetterPublisher(
            brokerPublisher.Object,
            new RabbitMqDeadLetterRouteResolver(),
            new FixedTimeProvider(FailedAt));
    }

    private static Func<IDictionary<string, object?>> CaptureHeaders(Mock<IRabbitMqPublisher> brokerPublisher)
    {
        IDictionary<string, object?>? captured = null;

        brokerPublisher
            .Setup(x => x.PublishAsync(
                It.IsAny<string>(),
                It.IsAny<string>(),
                true,
                It.IsAny<BasicProperties>(),
                It.IsAny<ReadOnlyMemory<byte>>(),
                It.IsAny<CancellationToken>()))
            .Callback<string, string, bool, BasicProperties, ReadOnlyMemory<byte>, CancellationToken>(
                (_, _, _, properties, _, _) => captured = properties.Headers)
            .Returns(Task.CompletedTask);

        return () => Assert.IsAssignableFrom<IDictionary<string, object?>>(captured);
    }

    private static Exception CreateThrownException(string message)
    {
        try
        {
            throw new InvalidOperationException(message);
        }
        catch (InvalidOperationException exception)
        {
            return exception;
        }
    }

    private static RabbitMqConsumeContext CreateContext(
        ReadOnlyMemory<byte> body,
        IReadOnlyBasicProperties properties)
    {
        return new RabbitMqConsumeContext(
            "events/clients/subscription/billing-service",
            "events/clients",
            "client-created-event",
            properties,
            body);
    }

    private sealed class FixedTimeProvider(DateTimeOffset utcNow) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => utcNow;
    }
}