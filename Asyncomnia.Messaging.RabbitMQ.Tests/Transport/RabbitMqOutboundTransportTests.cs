using System.Text;
using Asyncomnia.Messaging.RabbitMQ;
using Asyncomnia.Messaging.RabbitMQ.Infrastructure.Amqp.Publishing;
using Asyncomnia.Messaging.RabbitMQ.Infrastructure.Amqp.Serialization;
using Asyncomnia.Messaging.RabbitMQ.Infrastructure.Amqp.Topology;
using Asyncomnia.Messaging.RabbitMQ.Transport;
using Asyncomnia.Messaging.Transport;
using Microsoft.Extensions.Options;
using Moq;
using RabbitMQ.Client;

namespace Asyncomnia.Messaging.RabbitMQ.Tests.Transport;

public sealed class RabbitMqOutboundTransportTests
{
    private const string EventContract = "events/clients/client-created";
    private const string CommandContract = "commands/long-work-job/start-long-work-job";

    [Fact]
    public async Task DispatchAsync_ForEvent_DeclaresExchangeAndPublishesBodyAsIs()
    {
        var exchangeCreator =
            new Mock<IRabbitMqExchangeCreator>(MockBehavior.Strict);
        var publisher =
            new Mock<IRabbitMqPublisher>(MockBehavior.Strict);

        var transport = CreateTransport(exchangeCreator, publisher);
        var messageId = Guid.NewGuid();
        var correlationId = Guid.NewGuid();
        var createdAt = new DateTimeOffset(
            2026,
            11,
            6,
            12,
            30,
            45,
            TimeSpan.Zero);
        var metadata = new MessageMetadata(messageId, createdAt)
        {
            CorrelationId = correlationId
        };
        const string messageJson = "{\"clientName\":\"Acme\",\"unknownField\":1}";
        var message = CreateMessage(EventContract, messageJson, metadata);

        using var cancellationSource = new CancellationTokenSource();
        var token = cancellationSource.Token;
        BasicProperties? publishedProperties = null;
        ReadOnlyMemory<byte> publishedBody = default;
        var sequence = new MockSequence();
        exchangeCreator
            .InSequence(sequence)
            .Setup(x => x.EnsureDeclaredAsync(
                "events/clients",
                true,
                token))
            .Returns(Task.CompletedTask);
        publisher
            .InSequence(sequence)
            .Setup(x => x.PublishAsync(
                "events/clients",
                "client-created",
                false,
                It.IsAny<BasicProperties>(),
                It.IsAny<ReadOnlyMemory<byte>>(),
                token))
            .Callback<string, string, bool, BasicProperties,
                ReadOnlyMemory<byte>, CancellationToken>(
                (_, _, _, properties, body, _) =>
                {
                    publishedProperties = properties;
                    publishedBody = body;
                })
            .Returns(Task.CompletedTask);

        await transport.DispatchAsync(message, token);

        Assert.Equal(messageJson, Encoding.UTF8.GetString(publishedBody.Span));
        Assert.NotNull(publishedProperties);
        Assert.Equal(
            RabbitMqMessagePropertiesMapper.JsonContentType,
            publishedProperties.ContentType);
        Assert.Equal(
            RabbitMqMessagePropertiesMapper.Utf8ContentEncoding,
            publishedProperties.ContentEncoding);
        Assert.Equal(EventContract, publishedProperties.Type);
        Assert.Equal(
            messageId.ToString("D"),
            publishedProperties.MessageId);
        Assert.Equal(
            correlationId.ToString("D"),
            publishedProperties.CorrelationId);
        Assert.Equal(
            createdAt.ToUnixTimeSeconds(),
            publishedProperties.Timestamp.UnixTime);
        Assert.Equal(
            DeliveryModes.Persistent,
            publishedProperties.DeliveryMode);
        exchangeCreator.VerifyAll();
        publisher.VerifyAll();
    }

    [Fact]
    public async Task DispatchAsync_ForCommandWithoutCorrelationId_PublishesAsMandatoryWithoutCorrelationId()
    {
        var exchangeCreator =
            new Mock<IRabbitMqExchangeCreator>(MockBehavior.Strict);
        var publisher =
            new Mock<IRabbitMqPublisher>(MockBehavior.Strict);
        var transport = CreateTransport(exchangeCreator, publisher);
        const string messageJson = "{\"jobId\":\"5d6a2c1e-8f0b-4f4e-9d61-2b0f8c3a7e11\"}";
        var message = CreateMessage(CommandContract, messageJson);
        BasicProperties? publishedProperties = null;
        ReadOnlyMemory<byte> publishedBody = default;
        exchangeCreator
            .Setup(x => x.EnsureDeclaredAsync(
                "commands/long-work-job",
                false,
                CancellationToken.None))
            .Returns(Task.CompletedTask);
        publisher
            .Setup(x => x.PublishAsync(
                "commands/long-work-job",
                "start-long-work-job",
                true,
                It.IsAny<BasicProperties>(),
                It.IsAny<ReadOnlyMemory<byte>>(),
                CancellationToken.None))
            .Callback<string, string, bool, BasicProperties,
                ReadOnlyMemory<byte>, CancellationToken>(
                (_, _, _, properties, body, _) =>
                {
                    publishedProperties = properties;
                    publishedBody = body;
                })
            .Returns(Task.CompletedTask);

        await transport.DispatchAsync(message);

        Assert.Equal(messageJson, Encoding.UTF8.GetString(publishedBody.Span));
        Assert.NotNull(publishedProperties);
        Assert.Equal(CommandContract, publishedProperties.Type);
        Assert.Null(publishedProperties.CorrelationId);
        exchangeCreator.VerifyAll();
        publisher.VerifyAll();
    }

    [Theory]
    [InlineData("Asyncomnia.Messaging.RabbitMQ.Tests.TestDoubles.ClientCreatedEvent, Asyncomnia.Messaging.RabbitMQ.Tests")]
    [InlineData("events/clients")]
    [InlineData("queries/clients/client-created")]
    public async Task DispatchAsync_WithInvalidContractType_ThrowsBeforeUsingTransportDependencies(string contractType)
    {
        var exchangeCreator =
            new Mock<IRabbitMqExchangeCreator>(MockBehavior.Strict);
        var publisher =
            new Mock<IRabbitMqPublisher>(MockBehavior.Strict);
        var transport = CreateTransport(exchangeCreator, publisher);

        await Assert.ThrowsAsync<FormatException>(
            () => transport.DispatchAsync(CreateMessage(contractType)));

        exchangeCreator.VerifyNoOtherCalls();
        publisher.VerifyNoOtherCalls();
    }

    [Fact]
    public async Task DispatchAsync_WhenExchangeDeclarationFails_DoesNotPublishAndPropagatesException()
    {
        var exchangeCreator =
            new Mock<IRabbitMqExchangeCreator>(MockBehavior.Strict);
        var publisher =
            new Mock<IRabbitMqPublisher>(MockBehavior.Strict);
        var transport = CreateTransport(exchangeCreator, publisher);
        var declarationException =
            new InvalidOperationException("declaration failed");
        exchangeCreator
            .Setup(x => x.EnsureDeclaredAsync(
                "events/clients",
                true,
                CancellationToken.None))
            .ThrowsAsync(declarationException);

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(
            () => transport.DispatchAsync(CreateMessage()));

        Assert.Same(declarationException, exception);
        exchangeCreator.VerifyAll();
        publisher.VerifyNoOtherCalls();
    }

    [Fact]
    public async Task DispatchAsync_WhenPublicationFails_PropagatesException()
    {
        var exchangeCreator =
            new Mock<IRabbitMqExchangeCreator>(MockBehavior.Strict);
        var publisher =
            new Mock<IRabbitMqPublisher>(MockBehavior.Strict);
        var transport = CreateTransport(exchangeCreator, publisher);
        var publicationException =
            new InvalidOperationException("publication failed");
        exchangeCreator
            .Setup(x => x.EnsureDeclaredAsync(
                "events/clients",
                true,
                CancellationToken.None))
            .Returns(Task.CompletedTask);
        publisher
            .Setup(x => x.PublishAsync(
                "events/clients",
                "client-created",
                false,
                It.IsAny<BasicProperties>(),
                It.IsAny<ReadOnlyMemory<byte>>(),
                CancellationToken.None))
            .ThrowsAsync(publicationException);

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(
            () => transport.DispatchAsync(CreateMessage()));

        Assert.Same(publicationException, exception);
        exchangeCreator.VerifyAll();
        publisher.VerifyAll();
    }

    [Fact]
    public async Task DispatchAsync_WithNullMessage_ThrowsBeforeUsingTransportDependencies()
    {
        var exchangeCreator =
            new Mock<IRabbitMqExchangeCreator>(MockBehavior.Strict);
        var publisher =
            new Mock<IRabbitMqPublisher>(MockBehavior.Strict);
        var transport = CreateTransport(exchangeCreator, publisher);

        await Assert.ThrowsAsync<ArgumentNullException>(
            () => transport.DispatchAsync(null!));

        exchangeCreator.VerifyNoOtherCalls();
        publisher.VerifyNoOtherCalls();
    }

    [Fact]
    public async Task DispatchAsync_ForEventWhenUnroutableCaptureIsDisabled_DeclaresExchangeWithoutFallback()
    {
        var exchangeCreator =
            new Mock<IRabbitMqExchangeCreator>(MockBehavior.Strict);
        var publisher =
            new Mock<IRabbitMqPublisher>(MockBehavior.Strict);
        var transport = CreateTransport(
            exchangeCreator,
            publisher,
            captureUnroutableEvents: false);
        exchangeCreator
            .Setup(x => x.EnsureDeclaredAsync(
                "events/clients",
                false,
                CancellationToken.None))
            .Returns(Task.CompletedTask);
        publisher
            .Setup(x => x.PublishAsync(
                "events/clients",
                "client-created",
                false,
                It.IsAny<BasicProperties>(),
                It.IsAny<ReadOnlyMemory<byte>>(),
                CancellationToken.None))
            .Returns(Task.CompletedTask);

        await transport.DispatchAsync(CreateMessage());

        exchangeCreator.VerifyAll();
        publisher.VerifyAll();
    }

    [Fact]
    public async Task DispatchAsync_WhenCancellationWasAlreadyRequested_DoesNotUseTransportDependencies()
    {
        var exchangeCreator =
            new Mock<IRabbitMqExchangeCreator>(MockBehavior.Strict);
        var publisher =
            new Mock<IRabbitMqPublisher>(MockBehavior.Strict);
        var transport = CreateTransport(exchangeCreator, publisher);
        using var cancellationSource = new CancellationTokenSource();
        cancellationSource.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => transport.DispatchAsync(
                CreateMessage(),
                cancellationSource.Token));

        exchangeCreator.VerifyNoOtherCalls();
        publisher.VerifyNoOtherCalls();
    }

    [Fact]
    public void Constructor_WithNullDependencies_Throws()
    {
        var exchangeCreator =
            new Mock<IRabbitMqExchangeCreator>(MockBehavior.Strict);
        var publisher =
            new Mock<IRabbitMqPublisher>(MockBehavior.Strict);

        var exchangeCreatorException = Assert.Throws<ArgumentNullException>(
            () => new RabbitMqOutboundTransport(
                null!,
                publisher.Object,
                Options.Create(new RabbitMqOptions())));
        var publisherException = Assert.Throws<ArgumentNullException>(
            () => new RabbitMqOutboundTransport(
                exchangeCreator.Object,
                null!,
                Options.Create(new RabbitMqOptions())));
        var optionsException = Assert.Throws<ArgumentNullException>(
            () => new RabbitMqOutboundTransport(
                exchangeCreator.Object,
                publisher.Object,
                null!));

        Assert.Equal("exchangeCreator", exchangeCreatorException.ParamName);
        Assert.Equal("rabbitMqPublisher", publisherException.ParamName);
        Assert.Equal("options", optionsException.ParamName);
    }

    private static RabbitMqOutboundTransport CreateTransport(
        Mock<IRabbitMqExchangeCreator> exchangeCreator,
        Mock<IRabbitMqPublisher> publisher,
        bool captureUnroutableEvents = true)
    {
        return new RabbitMqOutboundTransport(
            exchangeCreator.Object,
            publisher.Object,
            Options.Create(new RabbitMqOptions
            {
                CaptureUnroutableEvents = captureUnroutableEvents
            }));
    }

    private static OutboundMessage CreateMessage(
        string contractType = EventContract,
        string messageJson = "{\"clientName\":\"Acme\"}",
        MessageMetadata? metadata = null)
    {
        return new OutboundMessage(
            contractType,
            Encoding.UTF8.GetBytes(messageJson),
            metadata ?? new MessageMetadata(Guid.NewGuid(), DateTimeOffset.UtcNow));
    }
}