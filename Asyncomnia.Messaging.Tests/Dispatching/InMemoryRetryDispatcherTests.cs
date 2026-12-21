using Asyncomnia.Messaging.DependencyInjection;
using Asyncomnia.Messaging.Dispatching;
using Asyncomnia.Messaging.Tests.TestDoubles;
using Microsoft.Extensions.DependencyInjection;

namespace Asyncomnia.Messaging.Tests.Dispatching;

// In-memory retries wrap the whole processing attempt (new DI scope + transaction) in the transport consumer,
// so the dispatcher must never retry handlers itself. Retry behavior is covered by RabbitMqMessageConsumerTests.
public sealed class InMemoryRetryDispatcherTests
{
    [Fact]
    public async Task DispatchEventAsync_WithInMemoryRetriesConfigured_DoesNotRetryFailingHandler()
    {
        var probe = new InMemoryRetryHandlerProbe();
        var services = new ServiceCollection();
        services.AddSingleton(probe);
        services
            .AddAsyncomniaMessaging()
            .RegisterEventHandler<
                TestEvent,
                SuccessfulRetryEventHandler>()
            .RegisterEventHandler<
                TestEvent,
                TransientRetryEventHandler>()
            .UseInMemoryRetries(options => options.Immediately(2));
        await using var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();
        var dispatcher = scope.ServiceProvider
            .GetRequiredService<IMessageHandlerDispatcher>();

        await Assert.ThrowsAsync<InvalidOperationException>(
            () => dispatcher.DispatchEventAsync(
                TestEnvelopeFactory.Create(new TestEvent("value"))));

        Assert.Equal(1, probe.SuccessfulEventCalls);
        Assert.Equal(1, probe.TransientEventCalls);
    }

    [Fact]
    public async Task DispatchCommandAsync_WithInMemoryRetriesConfigured_ExecutesHandlerOnce()
    {
        var probe = new InMemoryRetryHandlerProbe();
        var services = new ServiceCollection();
        services.AddSingleton(probe);
        services
            .AddAsyncomniaMessaging()
            .RegisterCommandHandler<
                TestCommand,
                FailingRetryCommandHandler>()
            .UseInMemoryRetries(options => options.Immediately(2));
        await using var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();
        var dispatcher = scope.ServiceProvider
            .GetRequiredService<IMessageHandlerDispatcher>();

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(
            () => dispatcher.DispatchCommandAsync(
                TestEnvelopeFactory.Create(new TestCommand("value"))));

        Assert.Same(probe.CommandException, exception);
        Assert.Equal(1, probe.CommandCalls);
    }

    [Fact]
    public async Task DispatchCommandAsync_WithoutRetryConfiguration_ExecutesHandlerOnce()
    {
        var probe = new InMemoryRetryHandlerProbe();
        var services = new ServiceCollection();
        services.AddSingleton(probe);
        services
            .AddAsyncomniaMessaging()
            .RegisterCommandHandler<
                TestCommand,
                FailingRetryCommandHandler>();
        await using var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();
        var dispatcher = scope.ServiceProvider
            .GetRequiredService<IMessageHandlerDispatcher>();

        await Assert.ThrowsAsync<InvalidOperationException>(
            () => dispatcher.DispatchCommandAsync(
                TestEnvelopeFactory.Create(new TestCommand("value"))));

        Assert.Equal(1, probe.CommandCalls);
    }
}
