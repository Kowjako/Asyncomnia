using Asyncomnia.Messaging.DependencyInjection;
using Asyncomnia.Messaging.RabbitMQ.Infrastructure.Amqp.Channels;
using Asyncomnia.Messaging.RabbitMQ.Infrastructure.Amqp.Connection;
using Asyncomnia.Messaging.RabbitMQ.IntegrationTests.Infrastructure;
using Asyncomnia.Messaging.RabbitMQ.IntegrationTests.TestDoubles;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using RabbitMQ.Client.Exceptions;

namespace Asyncomnia.Messaging.RabbitMQ.IntegrationTests.Resilience;

// Consumer behavior when its channel, the connection or the whole broker fails.
// The consumer must keep receiving messages without restarting the application,
// and recovery must never end with more than one consumer per subscription queue.
[Collection(RabbitMqResilienceCollection.Name)]
public sealed class RabbitMqConsumerResilienceIntegrationTests(RabbitMqResilienceContainerFixture fixture) : IAsyncLifetime
{
    private static readonly TimeSpan OperationTimeout = TimeSpan.FromSeconds(15);

    // Client retries recovery every 5 seconds (NetworkRecoveryInterval)
    private static readonly TimeSpan RecoveryTimeout = TimeSpan.FromSeconds(60);

    public Task InitializeAsync()
    {
        return fixture.EnsureBrokerHealthyAsync();
    }

    public Task DisposeAsync()
    {
        return fixture.EnsureBrokerHealthyAsync();
    }

    [Fact]
    public async Task BrokerRestart_ConsumerResumesConsuming()
    {
        var endpointName = CreateEndpointName();
        var queue = SubscriptionQueue(endpointName);
        var probe = new MessageProbe<ClientCreatedEvent>();
        using var host = CreateHost(endpointName, probe);
        await host.StartAsync();

        try
        {
            await WaitForConsumerCountAsync(queue, 1, OperationTimeout);

            await fixture.StopBrokerAsync();
            await fixture.StartBrokerAsync();
            await WaitForConsumerCountAsync(queue, 1, RecoveryTimeout);

            var @event = new ClientCreatedEvent(Guid.NewGuid(), "Acme");
            await PublishAsync(host, @event);

            var handled = await WaitForMessageAsync(probe);
            Assert.Equal(@event, handled.Message);
        }
        finally
        {
            await StopHostAsync(host);
        }
    }

    [Fact]
    public async Task RepeatedConnectionLoss_KeepsExactlyOneConsumer()
    {
        const int connectionDrops = 3;
        var endpointName = CreateEndpointName();
        var queue = SubscriptionQueue(endpointName);
        var probe = new MessageProbe<ClientCreatedEvent>();
        using var host = CreateHost(endpointName, probe);
        await host.StartAsync();

        try
        {
            await WaitForConsumerCountAsync(queue, 1, OperationTimeout);

            for (var drop = 1; drop <= connectionDrops; drop++)
            {
                await fixture.CloseAllConnectionsAsync();
                await WaitForConsumerCountAsync(queue, 0, OperationTimeout);
                await WaitForConsumerCountAsync(queue, 1, RecoveryTimeout);
            }

            // Give a possible duplicate (library recovery + own re-creation) time to show up
            await Task.Delay(TimeSpan.FromSeconds(2));

            Assert.Equal(1u, (await fixture.GetQueueStatsAsync(queue)).ConsumerCount);
            Assert.Equal(1, await fixture.CountConnectionsAsync());

            var @event = new ClientCreatedEvent(Guid.NewGuid(), "Acme");
            await PublishAsync(host, @event);

            var handled = await WaitForMessageAsync(probe);
            Assert.Equal(@event, handled.Message);
        }
        finally
        {
            await StopHostAsync(host);
        }
    }

    // Fails until consumers are re-created after a channel-level close (automatic recovery
    // of RabbitMQ.Client covers only connection failures, not a channel closed by the broker).
    [Fact]
    public async Task ConsumerChannelClosedByBroker_ConsumerResumesConsuming()
    {
        var endpointName = CreateEndpointName();
        var queue = SubscriptionQueue(endpointName);
        var probe = new MessageProbe<ClientCreatedEvent>();
        using var host = CreateHost(endpointName, probe);
        await host.StartAsync();

        try
        {
            await WaitForConsumerCountAsync(queue, 1, OperationTimeout);
            var channelFactory = host.Services.GetRequiredService<TrackingChannelFactory>();
            var consumerChannel = Assert.Single(channelFactory.ConsumerChannels);

            // Channel-level error (404 NOT_FOUND): the broker closes the consumer channel, the connection stays open
            await Assert.ThrowsAnyAsync<OperationInterruptedException>(
                () => consumerChannel.ExchangeDeclarePassiveAsync($"asyncomnia-missing-{Guid.NewGuid():N}"));
            await WaitForConsumerCountAsync(queue, 0, OperationTimeout);

            await WaitForConsumerCountAsync(queue, 1, RecoveryTimeout);

            var @event = new ClientCreatedEvent(Guid.NewGuid(), "Acme");
            await PublishAsync(host, @event);

            var handled = await WaitForMessageAsync(probe);
            Assert.Equal(@event, handled.Message);
        }
        finally
        {
            await StopHostAsync(host);
        }
    }

    // Deleting a queue is an administrative decision: the consumer stops and nothing re-declares the queue,
    // neither the supervisor nor RabbitMQ.Client topology recovery after a connection failure.
    [Fact]
    public async Task QueueDeletedByAdministrator_ConsumerStopsAndQueueIsNotRecreated()
    {
        var endpointName = CreateEndpointName();
        var queue = SubscriptionQueue(endpointName);
        var probe = new MessageProbe<ClientCreatedEvent>();
        using var host = CreateHost(endpointName, probe);
        await host.StartAsync();

        try
        {
            await WaitForConsumerCountAsync(queue, 1, OperationTimeout);
            var connection = await host.Services
                .GetRequiredService<IRabbitMqConnectionProvider>()
                .GetConnectionAsync();

            await fixture.DeleteQueueAsync(queue);

            // basic.cancel -> supervisor tries to consume -> 404 -> consumer stopped and its channel released
            await Eventually.UntilAsync(
                async () => await fixture.CountChannelsAsync() == 0,
                OperationTimeout,
                "the supervisor should give up and release the consumer channel");
            Assert.False(await fixture.QueueExistsAsync(queue));

            await fixture.CloseAllConnectionsAsync();
            await Eventually.UntilAsync(() => !connection.IsOpen, OperationTimeout, "the client should notice the closed connection");
            await Eventually.UntilAsync(() => connection.IsOpen, RecoveryTimeout, "automatic recovery should reconnect");

            // Give topology recovery or the supervisor a chance to (wrongly) re-declare the queue
            await Task.Delay(TimeSpan.FromSeconds(3));

            Assert.False(await fixture.QueueExistsAsync(queue));
            Assert.Equal(0, await fixture.CountChannelsAsync());
            Assert.Equal(1, await fixture.CountConnectionsAsync());
        }
        finally
        {
            await StopHostAsync(host);
        }
    }

    private IHost CreateHost(string endpointName, MessageProbe<ClientCreatedEvent> probe)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(probe);

        // Registered before UseRabbitMq, so its TryAdd keeps the tracking factory
        builder.Services.AddSingleton(services => new TrackingChannelFactory(
            new RabbitMqChannelFactory(services.GetRequiredService<IRabbitMqConnectionProvider>())));
        builder.Services.AddSingleton<IRabbitMqChannelFactory>(services => services.GetRequiredService<TrackingChannelFactory>());

        builder.Services
            .AddAsyncomniaMessaging()
            .RegisterEventHandler<ClientCreatedEvent, ClientCreatedEventHandler>()
            .UseRabbitMq(rabbitMq =>
            {
                rabbitMq.ConnectionString = fixture.ConnectionString;
                rabbitMq.ConfigureConsumer(endpointName);
            });

        return builder.Build();
    }

    private async Task WaitForConsumerCountAsync(string queue, uint expected, TimeSpan timeout)
    {
        await Eventually.UntilAsync(
            async () => (await fixture.GetQueueStatsAsync(queue)).ConsumerCount == expected,
            timeout,
            $"queue '{queue}' should have {expected} consumer(s)");
    }

    private static async Task PublishAsync(IHost host, ClientCreatedEvent @event)
    {
        using var timeout = new CancellationTokenSource(OperationTimeout);
        await using var scope = host.Services.CreateAsyncScope();
        var publisher = scope.ServiceProvider.GetRequiredService<IEventPublisher>();

        await publisher.PublishAsync(@event, token: timeout.Token);
    }

    private static async Task<HandledMessage<ClientCreatedEvent>> WaitForMessageAsync(MessageProbe<ClientCreatedEvent> probe)
    {
        using var timeout = new CancellationTokenSource(OperationTimeout);
        return await probe.WaitAsync(timeout.Token);
    }

    private static async Task StopHostAsync(IHost host)
    {
        using var timeout = new CancellationTokenSource(OperationTimeout);
        await host.StopAsync(timeout.Token);
    }

    private static string CreateEndpointName()
    {
        return $"resilience-{Guid.NewGuid():N}";
    }

    private static string SubscriptionQueue(string endpointName)
    {
        return $"events/clients/subscription/{endpointName}";
    }
}
