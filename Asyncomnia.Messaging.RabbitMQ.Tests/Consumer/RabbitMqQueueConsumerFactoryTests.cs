using System.Collections.Frozen;
using Asyncomnia.Messaging.Dispatching;
using Asyncomnia.Messaging.Internal.Serialization;
using Asyncomnia.Messaging.RabbitMQ;
using Asyncomnia.Messaging.RabbitMQ.Consumer;
using Asyncomnia.Messaging.RabbitMQ.Consumer.DeadLettering;
using Asyncomnia.Messaging.RabbitMQ.Consumer.Retry;
using Asyncomnia.Messaging.RabbitMQ.Consumer.Unhandled;
using Asyncomnia.Messaging.RabbitMQ.Infrastructure.Amqp.Channels;
using Asyncomnia.Messaging.RabbitMQ.Infrastructure.Amqp.Connection;
using Asyncomnia.Messaging.RabbitMQ.Infrastructure.Amqp.Publishing;
using Asyncomnia.Messaging.Retry;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;

namespace Asyncomnia.Messaging.RabbitMQ.Tests.Consumer;

public sealed class RabbitMqQueueConsumerFactoryTests
{
    private const string QueueName = "events/clients/subscription/test-service";

    [Fact]
    public async Task StartAsync_AppliesSettingsAndStartsSupervisedConsumerForSubscriptionQueue()
    {
        var channel = CreateConsumerChannel();
        IAsyncBasicConsumer? capturedConsumer = null;
        channel
            .Setup(x => x.BasicQosAsync(0, 3, false, CancellationToken.None))
            .Returns(Task.CompletedTask);
        channel
            .Setup(x => x.BasicConsumeAsync(
                QueueName,
                false,
                string.Empty,
                false,
                false,
                null,
                It.IsAny<IAsyncBasicConsumer>(),
                CancellationToken.None))
            .Callback<string, bool, string, bool, bool, IDictionary<string, object?>?, IAsyncBasicConsumer, CancellationToken>(
                (_, _, _, _, _, _, consumer, _) => capturedConsumer = consumer)
            .ReturnsAsync("consumer-tag");
        var channelFactory = new Mock<IRabbitMqChannelFactory>(MockBehavior.Strict);
        CreateChannelOptions? capturedOptions = null;
        channelFactory
            .Setup(x => x.CreateAsync(
                It.IsAny<CreateChannelOptions>(),
                CancellationToken.None))
            .Callback<CreateChannelOptions?, CancellationToken>(
                (options, _) => capturedOptions = options)
            .ReturnsAsync(channel.Object);
        await using var dependencies = CreateFactory(channelFactory.Object);
        var subscription = CreateSubscription(new RabbitMqSubscriptionSettings(
            RabbitMqQueueType.Quorum,
            false,
            3,
            4));

        var result = await dependencies.Factory.StartAsync(subscription);
        await result.DisposeAsync();

        Assert.IsType<RabbitMqSubscriptionConsumer>(result);
        Assert.NotNull(capturedConsumer);
        Assert.Same(channel.Object, capturedConsumer!.Channel);
        Assert.NotNull(capturedOptions);
        Assert.False(capturedOptions!.PublisherConfirmationsEnabled);
        Assert.False(capturedOptions.PublisherConfirmationTrackingEnabled);
        Assert.Equal((ushort)4, capturedOptions.ConsumerDispatchConcurrency);
        channelFactory.VerifyAll();
        channel.VerifyAll();
    }

    [Fact]
    public async Task StartAsync_WhenCancellationIsAlreadyRequested_DoesNotCreateChannel()
    {
        var channelFactory = new Mock<IRabbitMqChannelFactory>(MockBehavior.Strict);
        await using var dependencies = CreateFactory(channelFactory.Object);
        using var cancellationTokenSource = new CancellationTokenSource();
        cancellationTokenSource.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => dependencies.Factory.StartAsync(
                CreateSubscription(new RabbitMqSubscriptionSettings(
                    RabbitMqQueueType.Quorum,
                    false,
                    1,
                    1)),
                cancellationTokenSource.Token));

        channelFactory.VerifyNoOtherCalls();
    }

    [Fact]
    public async Task StartAsync_WhenSubscriptionIsNull_DoesNotCreateChannel()
    {
        var channelFactory = new Mock<IRabbitMqChannelFactory>(MockBehavior.Strict);
        await using var dependencies = CreateFactory(channelFactory.Object);

        await Assert.ThrowsAsync<ArgumentNullException>(
            () => dependencies.Factory.StartAsync(null!));

        channelFactory.VerifyNoOtherCalls();
    }

    [Fact]
    public async Task StartAsync_WhenConsumerRegistrationFails_DisposesChannelAndRethrows()
    {
        var expectedException = new InvalidOperationException("consume failed");
        var channel = CreateConsumerChannel();
        channel
            .Setup(x => x.BasicQosAsync(0, 1, false, CancellationToken.None))
            .Returns(Task.CompletedTask);
        channel
            .Setup(x => x.BasicConsumeAsync(
                It.IsAny<string>(),
                false,
                string.Empty,
                false,
                false,
                null,
                It.IsAny<IAsyncBasicConsumer>(),
                CancellationToken.None))
            .ThrowsAsync(expectedException);
        var channelFactory = new Mock<IRabbitMqChannelFactory>(MockBehavior.Strict);
        channelFactory
            .Setup(x => x.CreateAsync(
                It.IsAny<CreateChannelOptions>(),
                CancellationToken.None))
            .ReturnsAsync(channel.Object);
        await using var dependencies = CreateFactory(channelFactory.Object);

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(
            () => dependencies.Factory.StartAsync(
                CreateSubscription(new RabbitMqSubscriptionSettings(
                    RabbitMqQueueType.Quorum,
                    false,
                    1,
                    1))));

        Assert.Same(expectedException, exception);
        channelFactory.VerifyAll();
        channel.VerifyAll();
    }

    [Fact]
    public async Task StartAsync_WhenQueueDoesNotExist_StopsConsumerAndReleasesChannelWithoutThrowing()
    {
        var channel = CreateConsumerChannel();
        channel
            .Setup(x => x.BasicQosAsync(0, 1, false, CancellationToken.None))
            .Returns(Task.CompletedTask);
        channel
            .Setup(x => x.BasicConsumeAsync(
                QueueName,
                false,
                string.Empty,
                false,
                false,
                null,
                It.IsAny<IAsyncBasicConsumer>(),
                CancellationToken.None))
            .ThrowsAsync(new OperationInterruptedException(new ShutdownEventArgs(
                ShutdownInitiator.Peer,
                Constants.NotFound,
                $"NOT_FOUND - no queue '{QueueName}'")));
        var channelFactory = new Mock<IRabbitMqChannelFactory>(MockBehavior.Strict);
        channelFactory
            .Setup(x => x.CreateAsync(
                It.IsAny<CreateChannelOptions>(),
                CancellationToken.None))
            .ReturnsAsync(channel.Object);
        await using var dependencies = CreateFactory(channelFactory.Object);

        // A deleted queue is never re-declared, so its consumer is stopped instead of failing the host
        var result = await dependencies.Factory.StartAsync(
            CreateSubscription(new RabbitMqSubscriptionSettings(
                RabbitMqQueueType.Quorum,
                false,
                1,
                1)));

        // The dead channel is released right away, not when the application stops
        channel.Verify(x => x.DisposeAsync(), Times.Once);

        await result.DisposeAsync();

        channel.Verify(x => x.DisposeAsync(), Times.Once);
        channelFactory.Verify(
            x => x.CreateAsync(It.IsAny<CreateChannelOptions>(), It.IsAny<CancellationToken>()),
            Times.Once);
    }

    // Strict channel mock with the members every supervised consumer channel uses:
    // shutdown event subscription and disposal
    private static Mock<IChannel> CreateConsumerChannel()
    {
        var channel = new Mock<IChannel>(MockBehavior.Strict);
        channel.SetupAdd(x => x.ChannelShutdownAsync += It.IsAny<AsyncEventHandler<ShutdownEventArgs>>());
        channel.SetupRemove(x => x.ChannelShutdownAsync -= It.IsAny<AsyncEventHandler<ShutdownEventArgs>>());
        channel
            .Setup(x => x.DisposeAsync())
            .Returns(ValueTask.CompletedTask);

        return channel;
    }

    private static FactoryDependencies CreateFactory(IRabbitMqChannelFactory channelFactory)
    {
        var services = new ServiceCollection();
        var provider = services.BuildServiceProvider();
        var deadLetterPublisher = new Mock<IRabbitMqDeadLetterPublisher>(MockBehavior.Strict);
        var delayedRetryPublisher = new Mock<IRabbitMqDelayedRetryPublisher>(MockBehavior.Strict);
        var errorStrategy = new RabbitMqConsumeErrorStrategy(
            deadLetterPublisher.Object,
            delayedRetryPublisher.Object,
            Options.Create(new RabbitMqConsumerOptions()),
            NullLogger<RabbitMqConsumeErrorStrategy>.Instance);
        var unhandledStrategy = new RabbitMqUnhandledMessageStrategy(
            NullLogger<RabbitMqUnhandledMessageStrategy>.Instance,
            new RabbitMqUnhandledRouteResolver(),
            new Mock<IRabbitMqPublisher>(MockBehavior.Strict).Object);
        var messageConsumer = new RabbitMqMessageConsumer(
            provider.GetRequiredService<IServiceScopeFactory>(),
            new MessageJsonSerializer(),
            new InMemoryRetryExecutor(Options.Create(new InMemoryRetryOptions()), TimeProvider.System),
            new MessageDispatchCatalog([]),
            errorStrategy,
            unhandledStrategy);

        // Loose: the supervisor only subscribes to RecoverySucceededAsync and checks IsOpen
        var connection = new Mock<IConnection>();
        connection.SetupGet(x => x.IsOpen).Returns(true);
        var connectionProvider = new Mock<IRabbitMqConnectionProvider>();
        connectionProvider
            .Setup(x => x.GetConnectionAsync(It.IsAny<CancellationToken>()))
            .ReturnsAsync(connection.Object);

        return new FactoryDependencies(
            provider,
            new RabbitMqQueueConsumerFactory(
                channelFactory,
                connectionProvider.Object,
                messageConsumer,
                NullLogger<RabbitMqSubscriptionConsumer>.Instance));
    }

    private static RabbitMqSubscription CreateSubscription(RabbitMqSubscriptionSettings settings)
    {
        return new RabbitMqSubscription
        {
            ExchangeName = "events/clients",
            QueueName = "events/clients/subscription/test-service",
            Bindings = FrozenDictionary<Type, string>.Empty,
            Settings = settings
        };
    }

    private sealed record FactoryDependencies(
        ServiceProvider Provider,
        RabbitMqQueueConsumerFactory Factory) : IAsyncDisposable
    {
        public ValueTask DisposeAsync()
        {
            return Provider.DisposeAsync();
        }
    }
}
