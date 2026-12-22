using Asyncomnia.Messaging.DependencyInjection;
using Asyncomnia.Messaging.Inbound;
using Asyncomnia.Messaging.Tests.TestDoubles;
using Microsoft.Extensions.DependencyInjection;

namespace Asyncomnia.Messaging.Tests.Inbound;

public sealed class HandlerMessagePipelineTests
{
    [Fact]
    public async Task HandleAsync_ForEvent_InvokesAllRegisteredEventHandlers()
    {
        await using var provider = CreateProvider(builder => builder
            .RegisterEventHandler<TestEvent, FirstEventHandler>()
            .RegisterEventHandler<TestEvent, SecondEventHandler>());
        await using var scope = provider.CreateAsyncScope();
        var pipeline = scope.ServiceProvider.GetRequiredService<IInboundMessagePipeline>();
        var probe = provider.GetRequiredService<HandlerProbe>();
        var message = new TestEvent("value");
        var context = CreateContext("events/tests/test-event", message);
        using var cancellation = new CancellationTokenSource();

        await pipeline.HandleAsync(context, cancellation.Token);

        Assert.Equal(new[] { nameof(FirstEventHandler), nameof(SecondEventHandler) }, probe.Calls);
        Assert.All(probe.Messages, handledMessage => Assert.Same(message, handledMessage));
        Assert.All(probe.Metadata, metadata => Assert.Same(context.Metadata, metadata));
        Assert.All(probe.Tokens, token => Assert.Equal(cancellation.Token, token));
    }

    [Fact]
    public async Task HandleAsync_ForCommand_InvokesCommandHandler()
    {
        await using var provider = CreateProvider(builder => builder
            .RegisterCommandHandler<TestCommand, FirstCommandHandler>());
        await using var scope = provider.CreateAsyncScope();
        var pipeline = scope.ServiceProvider.GetRequiredService<IInboundMessagePipeline>();
        var probe = provider.GetRequiredService<HandlerProbe>();
        var message = new TestCommand("value");
        var context = CreateContext("commands/tests/test-command", message);
        using var cancellation = new CancellationTokenSource();

        await pipeline.HandleAsync(context, cancellation.Token);

        Assert.Equal(nameof(FirstCommandHandler), Assert.Single(probe.Calls));
        Assert.Same(message, Assert.Single(probe.Messages));
        Assert.Same(context.Metadata, Assert.Single(probe.Metadata));
        Assert.Equal(cancellation.Token, Assert.Single(probe.Tokens));
    }

    [Fact]
    public async Task HandleAsync_WhenContractIsNotRegistered_ThrowsWithContractType()
    {
        await using var provider = CreateProvider(builder => builder
            .RegisterEventHandler<TestEvent, FirstEventHandler>());
        await using var scope = provider.CreateAsyncScope();
        var pipeline = scope.ServiceProvider.GetRequiredService<IInboundMessagePipeline>();
        var probe = provider.GetRequiredService<HandlerProbe>();
        var context = CreateContext("events/tests/unknown-event", new TestEvent("value"));

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(
            () => pipeline.HandleAsync(context));

        Assert.Contains("events/tests/unknown-event", exception.Message);
        Assert.Empty(probe.Calls);
    }

    [Fact]
    public async Task HandleAsync_UsesHandlersFromCurrentScope()
    {
        await using var provider = CreateProvider(builder => builder
            .RegisterEventHandler<TestEvent, FirstEventHandler>());
        var probe = provider.GetRequiredService<HandlerProbe>();

        await using (var firstScope = provider.CreateAsyncScope())
        {
            var pipeline = firstScope.ServiceProvider.GetRequiredService<IInboundMessagePipeline>();
            await pipeline.HandleAsync(CreateContext("events/tests/test-event", new TestEvent("first")));
            await pipeline.HandleAsync(CreateContext("events/tests/test-event", new TestEvent("second")));
        }

        await using (var secondScope = provider.CreateAsyncScope())
        {
            var pipeline = secondScope.ServiceProvider.GetRequiredService<IInboundMessagePipeline>();
            await pipeline.HandleAsync(CreateContext("events/tests/test-event", new TestEvent("third")));
        }

        Assert.Equal(3, probe.HandlerInstances.Count);
        Assert.Equal(probe.HandlerInstances[0], probe.HandlerInstances[1]);
        Assert.NotEqual(probe.HandlerInstances[0], probe.HandlerInstances[2]);
    }

    [Fact]
    public async Task HandleAsync_WhenSameHandlerIsRegisteredTwice_InvokesItOnce()
    {
        await using var provider = CreateProvider(builder => builder
            .RegisterEventHandler<TestEvent, FirstEventHandler>()
            .RegisterEventHandler<TestEvent, FirstEventHandler>());
        await using var scope = provider.CreateAsyncScope();
        var pipeline = scope.ServiceProvider.GetRequiredService<IInboundMessagePipeline>();
        var probe = provider.GetRequiredService<HandlerProbe>();

        await pipeline.HandleAsync(CreateContext("events/tests/test-event", new TestEvent("value")));

        Assert.Equal(nameof(FirstEventHandler), Assert.Single(probe.Calls));
    }

    // In-memory retries wrap the whole processing attempt (new DI scope + transaction) in the transport consumer,
    // so the pipeline must never retry handlers itself. Retry behavior is covered by RabbitMqMessageConsumerTests.
    [Fact]
    public async Task HandleAsync_WithInMemoryRetriesConfigured_DoesNotRetryFailingEventHandler()
    {
        var retryProbe = new InMemoryRetryHandlerProbe();
        await using var provider = CreateProvider(
            builder => builder
                .RegisterEventHandler<TestEvent, SuccessfulRetryEventHandler>()
                .RegisterEventHandler<TestEvent, TransientRetryEventHandler>()
                .UseInMemoryRetries(options => options.Immediately(2)),
            services => services.AddSingleton(retryProbe));
        await using var scope = provider.CreateAsyncScope();
        var pipeline = scope.ServiceProvider.GetRequiredService<IInboundMessagePipeline>();

        await Assert.ThrowsAsync<InvalidOperationException>(
            () => pipeline.HandleAsync(CreateContext("events/tests/test-event", new TestEvent("value"))));

        Assert.Equal(1, retryProbe.SuccessfulEventCalls);
        Assert.Equal(1, retryProbe.TransientEventCalls);
    }

    [Fact]
    public async Task HandleAsync_WithInMemoryRetriesConfigured_ExecutesFailingCommandHandlerOnce()
    {
        var retryProbe = new InMemoryRetryHandlerProbe();
        await using var provider = CreateProvider(
            builder => builder
                .RegisterCommandHandler<TestCommand, FailingRetryCommandHandler>()
                .UseInMemoryRetries(options => options.Immediately(2)),
            services => services.AddSingleton(retryProbe));
        await using var scope = provider.CreateAsyncScope();
        var pipeline = scope.ServiceProvider.GetRequiredService<IInboundMessagePipeline>();

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(
            () => pipeline.HandleAsync(CreateContext("commands/tests/test-command", new TestCommand("value"))));

        Assert.Same(retryProbe.CommandException, exception);
        Assert.Equal(1, retryProbe.CommandCalls);
    }

    [Fact]
    public async Task HandleAsync_WhenContextIsNull_ThrowsArgumentNullException()
    {
        await using var provider = CreateProvider();
        await using var scope = provider.CreateAsyncScope();
        var pipeline = scope.ServiceProvider.GetRequiredService<IInboundMessagePipeline>();

        await Assert.ThrowsAsync<ArgumentNullException>(
            () => pipeline.HandleAsync(null!));
    }

    private static InboundMessageContext CreateContext(string contractType, IMessage message)
    {
        return new InboundMessageContext(
            "tests/subscription",
            contractType,
            message,
            new MessageMetadata(Guid.NewGuid(), DateTimeOffset.UtcNow));
    }

    private static ServiceProvider CreateProvider(
        Action<AsyncomniaMessagingBuilder>? configure = null,
        Action<IServiceCollection>? configureServices = null)
    {
        var services = new ServiceCollection();
        services.AddSingleton<HandlerProbe>();
        configureServices?.Invoke(services);

        var builder = services.AddAsyncomniaMessaging();
        configure?.Invoke(builder);

        return services.BuildServiceProvider();
    }
}