using Asyncomnia.Messaging.DependencyInjection;
using Asyncomnia.Messaging.Handlers;
using Asyncomnia.Messaging.Inbound;
using Asyncomnia.Messaging.Tests.TestDoubles;
using Microsoft.Extensions.DependencyInjection;

namespace Asyncomnia.Messaging.Tests.Dispatching;

public sealed class ConsumeFilterTests
{
    [Fact]
    public async Task HandleAsync_RunsGlobalAndTypedFiltersInRegistrationOrderAroundHandlers()
    {
        var (provider, probe) = CreateProvider(builder => builder
            .RegisterConsumeFilter(typeof(OuterConsumeFilter<>))
            .RegisterConsumeFilter<TestEvent, TestEventConsumeFilter>()
            .RegisterConsumeFilter(typeof(InnerConsumeFilter<>))
            .RegisterEventHandler<TestEvent, FirstEventHandler>());
        await using var _ = provider;

        await HandleAsync(provider, CreateEventContext());

        Assert.Equal(
            new[]
            {
                "outer:before",
                "typed:before",
                "inner:before",
                nameof(FirstEventHandler),
                "inner:after",
                "typed:after",
                "outer:after"
            },
            probe.Calls);
    }

    [Fact]
    public async Task HandleAsync_PassesEnvelopeAndCancellationTokenToFilter()
    {
        var (provider, probe) = CreateProvider(builder => builder
            .RegisterConsumeFilter<TestEvent, TestEventConsumeFilter>()
            .RegisterEventHandler<TestEvent, FirstEventHandler>());
        await using var _ = provider;
        var context = CreateEventContext();
        using var cancellation = new CancellationTokenSource();

        await HandleAsync(provider, context, cancellation.Token);

        // First entry is captured by the filter, second one by the handler
        Assert.Same(context.Message, probe.Messages[0]);
        Assert.Same(context.Metadata, probe.Metadata[0]);
        Assert.Equal(cancellation.Token, probe.Tokens[0]);
    }

    [Fact]
    public async Task HandleAsync_WhenFilterDoesNotCallNext_SkipsRemainingFiltersAndHandlers()
    {
        var (provider, probe) = CreateProvider(builder => builder
            .RegisterConsumeFilter(typeof(OuterConsumeFilter<>))
            .RegisterConsumeFilter(typeof(ShortCircuitConsumeFilter<>))
            .RegisterConsumeFilter(typeof(InnerConsumeFilter<>))
            .RegisterEventHandler<TestEvent, FirstEventHandler>());
        await using var _ = provider;

        await HandleAsync(provider, CreateEventContext());

        Assert.Equal(new[] { "outer:before", "short-circuit", "outer:after" }, probe.Calls);
    }

    [Fact]
    public async Task HandleAsync_WhenFilterThrows_PropagatesExceptionWithoutInvokingHandlers()
    {
        var (provider, probe) = CreateProvider(builder => builder
            .RegisterConsumeFilter(typeof(RejectingConsumeFilter<>))
            .RegisterEventHandler<TestEvent, FirstEventHandler>());
        await using var _ = provider;

        await Assert.ThrowsAsync<PermanentMessageException>(
            () => HandleAsync(provider, CreateEventContext()));

        Assert.Equal(new[] { "rejecting" }, probe.Calls);
    }

    [Fact]
    public async Task HandleAsync_ForEventWithMultipleHandlers_RunsFilterOnceAroundAllHandlers()
    {
        var (provider, probe) = CreateProvider(builder => builder
            .RegisterConsumeFilter(typeof(OuterConsumeFilter<>))
            .RegisterEventHandler<TestEvent, FirstEventHandler>()
            .RegisterEventHandler<TestEvent, SecondEventHandler>());
        await using var _ = provider;

        await HandleAsync(provider, CreateEventContext());

        Assert.Equal(
            new[] { "outer:before", nameof(FirstEventHandler), nameof(SecondEventHandler), "outer:after" },
            probe.Calls);
    }

    [Fact]
    public async Task HandleAsync_TypedFilter_DoesNotRunForOtherMessageTypes()
    {
        var (provider, probe) = CreateProvider(builder => builder
            .RegisterConsumeFilter<TestEvent, TestEventConsumeFilter>()
            .RegisterCommandHandler<TestCommand, FirstCommandHandler>());
        await using var _ = provider;

        await HandleAsync(provider, CreateCommandContext());

        Assert.Equal(new[] { nameof(FirstCommandHandler) }, probe.Calls);
    }

    [Fact]
    public async Task HandleAsync_OpenGenericFilterWithUnsatisfiedConstraint_IsSkipped()
    {
        var (provider, probe) = CreateProvider(builder => builder
            .RegisterConsumeFilter(typeof(EventOnlyConsumeFilter<>))
            .RegisterEventHandler<TestEvent, FirstEventHandler>()
            .RegisterCommandHandler<TestCommand, FirstCommandHandler>());
        await using var _ = provider;

        await HandleAsync(provider, CreateCommandContext());
        await HandleAsync(provider, CreateEventContext());

        Assert.Equal(
            new[] { nameof(FirstCommandHandler), "event-only", nameof(FirstEventHandler) },
            probe.Calls);
    }

    private static async Task HandleAsync(ServiceProvider provider, InboundMessageContext context, CancellationToken token = default)
    {
        await using var scope = provider.CreateAsyncScope();
        var pipeline = scope.ServiceProvider.GetRequiredService<IInboundMessagePipeline>();

        await pipeline.HandleAsync(context, token);
    }

    private static InboundMessageContext CreateEventContext()
    {
        return new InboundMessageContext(
            "tests/subscription",
            "events/tests/test-event",
            new TestEvent("value"),
            new MessageMetadata(Guid.NewGuid(), DateTimeOffset.UtcNow));
    }

    private static InboundMessageContext CreateCommandContext()
    {
        return new InboundMessageContext(
            "tests/subscription",
            "commands/tests/test-command",
            new TestCommand("value"),
            new MessageMetadata(Guid.NewGuid(), DateTimeOffset.UtcNow));
    }

    private static (ServiceProvider Provider, HandlerProbe Probe) CreateProvider(Action<AsyncomniaMessagingBuilder> configure)
    {
        var probe = new HandlerProbe();
        var services = new ServiceCollection();
        services.AddSingleton(probe);
        configure(services.AddAsyncomniaMessaging());

        return (services.BuildServiceProvider(), probe);
    }
}