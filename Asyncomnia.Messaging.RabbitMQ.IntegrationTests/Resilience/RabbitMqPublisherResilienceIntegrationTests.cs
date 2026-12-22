using System.Text;
using Asyncomnia.Messaging.RabbitMQ.Infrastructure.Amqp.Channels;
using Asyncomnia.Messaging.RabbitMQ.Infrastructure.Amqp.Connection;
using Asyncomnia.Messaging.RabbitMQ.Infrastructure.Amqp.Publishing;
using Asyncomnia.Messaging.RabbitMQ.IntegrationTests.Infrastructure;
using Asyncomnia.Messaging.RabbitMQ.IntegrationTests.TestDoubles;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;

namespace Asyncomnia.Messaging.RabbitMQ.IntegrationTests.Resilience;

// Publisher behavior when a channel, the connection or the whole broker fails.
// Messages are published to the default exchange with routing key = queue name,
// so every test owns a durable queue and can count what really reached the broker.
[Collection(RabbitMqResilienceCollection.Name)]
public sealed class RabbitMqPublisherResilienceIntegrationTests(RabbitMqResilienceContainerFixture fixture) : IAsyncLifetime
{
    private static readonly TimeSpan OperationTimeout = TimeSpan.FromSeconds(15);

    // Client retries recovery every 5 seconds (NetworkRecoveryInterval)
    private static readonly TimeSpan RecoveryTimeout = TimeSpan.FromSeconds(60);

    private static readonly byte[] Body = Encoding.UTF8.GetBytes("{\"name\":\"Acme\"}");

    private readonly List<string> _queues = [];

    public Task InitializeAsync()
    {
        return fixture.EnsureBrokerHealthyAsync();
    }

    public async Task DisposeAsync()
    {
        await fixture.EnsureBrokerHealthyAsync();

        foreach (var queue in _queues)
        {
            await fixture.DeleteQueueAsync(queue);
        }
    }

    [Fact]
    public async Task ClosedChannel_NextPublishCreatesNewChannel()
    {
        await using var publisher = CreatePublisher(channelCount: 1);
        var queue = await DeclareQueueAsync();
        await PublishAsync(publisher, queue);
        var firstChannel = Assert.Single(publisher.ChannelFactory.PublisherChannels);

        // Channel-level error (404 NOT_FOUND): the broker closes only this channel, the connection stays open
        await Assert.ThrowsAnyAsync<OperationInterruptedException>(
            () => firstChannel.ExchangeDeclarePassiveAsync($"asyncomnia-missing-{Guid.NewGuid():N}"));
        await Eventually.UntilAsync(() => !firstChannel.IsOpen, OperationTimeout, "the broker should close the channel");

        await PublishAsync(publisher, queue);

        Assert.Equal(2, publisher.ChannelFactory.PublisherChannels.Count);
        Assert.True(publisher.ChannelFactory.PublisherChannels[^1].IsOpen);
        Assert.Equal(2u, await fixture.GetMessageCountAsync(queue));
        await Eventually.UntilAsync(
            async () => await fixture.CountChannelsAsync() == 1,
            OperationTimeout,
            "only the replacement channel should stay open on the broker");
    }

    [Fact]
    public async Task BrokerRestart_PublishAfterRecoverySucceeds()
    {
        await using var publisher = CreatePublisher(channelCount: 1);
        var queue = await DeclareQueueAsync();
        await PublishAsync(publisher, queue);
        var connection = await publisher.GetConnectionAsync();

        await fixture.StopBrokerAsync();
        await Eventually.UntilAsync(() => !connection.IsOpen, OperationTimeout, "the client should notice the broker shutdown");
        await fixture.StartBrokerAsync();
        await Eventually.UntilAsync(() => connection.IsOpen, RecoveryTimeout, "automatic recovery should reconnect");

        await PublishAsync(publisher, queue);

        Assert.Equal(2u, await fixture.GetMessageCountAsync(queue));
        Assert.Same(connection, await publisher.GetConnectionAsync());
    }

    [Fact]
    public async Task PublishDuringRecovery_FailsWithinBoundedTime_AndPoolStaysUsable()
    {
        await using var publisher = CreatePublisher(channelCount: 1);
        var queue = await DeclareQueueAsync();
        await PublishAsync(publisher, queue);
        var connection = await publisher.GetConnectionAsync();

        await fixture.StopBrokerAsync();
        await Eventually.UntilAsync(() => !connection.IsOpen, OperationTimeout, "the client should notice the broker shutdown");

        using var callerTimeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var publishDuringRecovery = publisher.Publisher.PublishAsync(
            exchange: string.Empty,
            routingKey: queue,
            mandatory: true,
            CreateProperties(),
            Body,
            callerTimeout.Token);

        // Controlled outcome: a client error, or waiting until the caller's token cancels. Never a hang.
        var finished = await Task.WhenAny(publishDuringRecovery, Task.Delay(OperationTimeout));
        Assert.Same(publishDuringRecovery, finished);
        var exception = await Record.ExceptionAsync(() => publishDuringRecovery);
        Assert.True(
            exception is RabbitMQClientException or OperationCanceledException or IOException,
            $"Expected a controlled publish failure, but got: {exception?.ToString() ?? "success"}");

        await fixture.StartBrokerAsync();
        await Eventually.UntilAsync(() => connection.IsOpen, RecoveryTimeout, "automatic recovery should reconnect");

        // The failed publish must not leave the only pool slot broken
        await PublishAsync(publisher, queue);

        Assert.Equal(2u, await fixture.GetMessageCountAsync(queue));
    }

    [Fact]
    public async Task ConnectionLostWhileAwaitingConfirm_PublishFailsWithoutSilentRetry()
    {
        await using var publisher = CreatePublisher(channelCount: 1);
        var queue = await DeclareQueueAsync();
        await PublishAsync(publisher, queue);
        var connection = await publisher.GetConnectionAsync();

        await fixture.RaiseMemoryAlarmAsync();
        var (heldPublish, publishedBeforeBlock) = await StartPublishHeldByMemoryAlarmAsync(publisher, queue);

        await fixture.CloseAllConnectionsAsync();

        // TimeoutException here means the publish keeps waiting for a confirm that will never come
        var exception = await Record.ExceptionAsync(() => heldPublish.WaitAsync(OperationTimeout));
        Assert.IsAssignableFrom<RabbitMQClientException>(exception);

        await fixture.ClearMemoryAlarmAsync();
        await Eventually.UntilAsync(() => connection.IsOpen, RecoveryTimeout, "automatic recovery should reconnect");
        await Task.Delay(TimeSpan.FromSeconds(2));

        // The failed message must not be re-sent behind the caller's back after recovery
        Assert.Equal(1u + publishedBeforeBlock, await fixture.GetMessageCountAsync(queue));
    }

    [Fact]
    public async Task RepeatedConnectionLoss_DoesNotGrowNumberOfChannels()
    {
        const int channelCount = 2;
        const int connectionDrops = 3;
        await using var publisher = CreatePublisher(channelCount);
        var queue = await DeclareQueueAsync();

        // Slots are rented in FIFO order, so sequential publishes open the channel of every slot
        await PublishToEverySlotAsync(publisher, queue, channelCount);
        var connection = await publisher.GetConnectionAsync();

        for (var drop = 1; drop <= connectionDrops; drop++)
        {
            await fixture.CloseAllConnectionsAsync();
            await Eventually.UntilAsync(() => !connection.IsOpen, OperationTimeout, $"drop {drop}: the client should notice the closed connection");
            await Eventually.UntilAsync(
                () => connection.IsOpen && publisher.ChannelFactory.PublisherChannels.All(channel => channel.IsOpen),
                RecoveryTimeout,
                $"drop {drop}: automatic recovery should restore the connection and pool channels");

            await PublishToEverySlotAsync(publisher, queue, channelCount);
        }

        Assert.Equal(channelCount, publisher.ChannelFactory.PublisherChannels.Count);
        Assert.Same(connection, await publisher.GetConnectionAsync());
        Assert.Equal((uint)(channelCount * (connectionDrops + 1)), await fixture.GetMessageCountAsync(queue));
        await Eventually.UntilAsync(
            async () => await fixture.CountConnectionsAsync() == 1 && await fixture.CountChannelsAsync() == channelCount,
            OperationTimeout,
            "the broker should see one connection with one channel per pool slot");
    }

    [Fact]
    public async Task DisposeDuringPublish_WaitsForInFlightPublishBeforeClosingChannel()
    {
        var publisher = CreatePublisher(channelCount: 1);

        try
        {
            var queue = await DeclareQueueAsync();
            await PublishAsync(publisher, queue);

            await fixture.RaiseMemoryAlarmAsync();
            var (heldPublish, publishedBeforeBlock) = await StartPublishHeldByMemoryAlarmAsync(publisher, queue);

            var disposePool = publisher.ChannelPool.DisposeAsync().AsTask();
            await Task.Delay(TimeSpan.FromSeconds(1));

            Assert.False(disposePool.IsCompleted, "pool disposal must wait for the in-flight publish");
            Assert.False(heldPublish.IsCompleted, "in-flight publish must not be interrupted by disposal");

            await fixture.ClearMemoryAlarmAsync();
            await heldPublish.WaitAsync(OperationTimeout);
            await disposePool.WaitAsync(OperationTimeout);

            Assert.Equal(2u + publishedBeforeBlock, await fixture.GetMessageCountAsync(queue));
        }
        finally
        {
            await publisher.DisposeAsync();
        }
    }

    [Fact]
    public async Task PublishToMissingExchange_FailsAndNextPublishSucceeds()
    {
        await using var publisher = CreatePublisher(channelCount: 1);
        var queue = await DeclareQueueAsync();

        var exception = await Record.ExceptionAsync(() => publisher.Publisher.PublishAsync(
            exchange: $"asyncomnia-missing-{Guid.NewGuid():N}",
            routingKey: "any",
            mandatory: true,
            CreateProperties(),
            Body,
            CancellationToken.None).WaitAsync(OperationTimeout));
        Assert.IsAssignableFrom<RabbitMQClientException>(exception);

        await PublishAsync(publisher, queue);

        Assert.Equal(1u, await fixture.GetMessageCountAsync(queue));
    }

    // With a memory alarm the broker stops reading from a connection once it publishes, so the next
    // publish waits for a confirm that does not arrive. The publish that switches the connection to
    // "blocked" may still be processed, so keep publishing until one of them is really held.
    private static async Task<(Task HeldPublish, uint PublishedBeforeBlock)> StartPublishHeldByMemoryAlarmAsync(
        PublisherHarness publisher,
        string queue)
    {
        uint publishedBeforeBlock = 0;

        for (var attempt = 0; attempt < 5; attempt++)
        {
            var publish = publisher.Publisher.PublishAsync(
                exchange: string.Empty,
                routingKey: queue,
                mandatory: true,
                CreateProperties(),
                Body,
                CancellationToken.None);

            var finished = await Task.WhenAny(publish, Task.Delay(TimeSpan.FromSeconds(2)));

            if (finished != publish)
            {
                return (publish, publishedBeforeBlock);
            }

            await publish;
            publishedBeforeBlock++;
        }

        throw new InvalidOperationException("Memory alarm did not block publishing, the test cannot hold a publisher confirm.");
    }

    private static async Task PublishToEverySlotAsync(PublisherHarness publisher, string queue, int channelCount)
    {
        for (var i = 0; i < channelCount; i++)
        {
            await PublishAsync(publisher, queue);
        }
    }

    private static async Task PublishAsync(PublisherHarness publisher, string queue)
    {
        using var timeout = new CancellationTokenSource(OperationTimeout);

        await publisher.Publisher.PublishAsync(
            exchange: string.Empty,
            routingKey: queue,
            mandatory: true,
            CreateProperties(),
            Body,
            timeout.Token).WaitAsync(OperationTimeout);
    }

    private static BasicProperties CreateProperties()
    {
        return new BasicProperties
        {
            MessageId = Guid.NewGuid().ToString("D"),
            DeliveryMode = DeliveryModes.Persistent
        };
    }

    private async Task<string> DeclareQueueAsync()
    {
        var queue = $"asyncomnia-resilience-{Guid.NewGuid():N}";
        await fixture.DeclareDurableQueueAsync(queue);
        _queues.Add(queue);
        return queue;
    }

    private PublisherHarness CreatePublisher(int channelCount)
    {
        var options = Options.Create(new RabbitMqOptions
        {
            ConnectionString = fixture.ConnectionString,
            PublisherChannelCount = channelCount
        });

        var connectionProvider = new RabbitMqConnectionProvider(options);
        var channelFactory = new TrackingChannelFactory(new RabbitMqChannelFactory(connectionProvider));
        var channelPool = new RabbitMqChannelPool(channelFactory, options);

        return new PublisherHarness(connectionProvider, channelFactory, channelPool, new RabbitMqPublisher(channelPool));
    }

    private sealed record PublisherHarness(
        RabbitMqConnectionProvider ConnectionProvider,
        TrackingChannelFactory ChannelFactory,
        RabbitMqChannelPool ChannelPool,
        RabbitMqPublisher Publisher) : IAsyncDisposable
    {
        public async Task<IConnection> GetConnectionAsync()
        {
            return await ConnectionProvider.GetConnectionAsync();
        }

        public async ValueTask DisposeAsync()
        {
            await ChannelPool.DisposeAsync();
            await ConnectionProvider.DisposeAsync();
        }
    }
}
