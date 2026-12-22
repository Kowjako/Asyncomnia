using Asyncomnia.Messaging.Contracts;
using Asyncomnia.Messaging.Dispatching;
using Asyncomnia.Messaging.Handlers;
using Asyncomnia.Messaging.Tests.TestDoubles;
using Microsoft.Extensions.DependencyInjection;

namespace Asyncomnia.Messaging.Tests.Dispatching;

public sealed class MessageDispatchDescriptorFactoryTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void EventDescriptor_ContainsMessageTypeAndEventContract(bool useRuntimeType)
    {
        var descriptor = useRuntimeType
            ? MessageDispatchDescriptorFactory.Create(typeof(TestEvent))
            : MessageDispatchDescriptorFactory.CreateEvent<TestEvent>();

        Assert.Equal(typeof(TestEvent), descriptor.MessageType);
        Assert.Equal(MessageKind.Event, descriptor.Contract.Kind);
        Assert.Equal("events/tests/test-event", descriptor.Contract.Id);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void CommandDescriptor_ContainsMessageTypeAndCommandContract(bool useRuntimeType)
    {
        var descriptor = useRuntimeType
            ? MessageDispatchDescriptorFactory.Create(typeof(TestCommand))
            : MessageDispatchDescriptorFactory.CreateCommand<TestCommand>();

        Assert.Equal(typeof(TestCommand), descriptor.MessageType);
        Assert.Equal(MessageKind.Command, descriptor.Contract.Kind);
        Assert.Equal("commands/tests/test-command", descriptor.Contract.Id);
    }

    [Fact]
    public async Task EventDescriptor_InvokesAllEventHandlersWithMessageMetadataAndToken()
    {
        await using var provider = CreateProvider(services => services
            .AddScoped<IEventHandler<TestEvent>, FirstEventHandler>()
            .AddScoped<IEventHandler<TestEvent>, SecondEventHandler>());
        var probe = provider.GetRequiredService<HandlerProbe>();
        var message = new TestEvent("value");
        var metadata = CreateMetadata();
        using var cancellation = new CancellationTokenSource();

        await MessageDispatchDescriptorFactory.CreateEvent<TestEvent>()
            .InvokeHandlersAsync(provider, message, metadata, cancellation.Token);

        Assert.Equal(new[] { nameof(FirstEventHandler), nameof(SecondEventHandler) }, probe.Calls);
        Assert.All(probe.Messages, handledMessage => Assert.Same(message, handledMessage));
        Assert.All(probe.Metadata, handledMetadata => Assert.Same(metadata, handledMetadata));
        Assert.All(probe.Tokens, token => Assert.Equal(cancellation.Token, token));
    }

    [Fact]
    public async Task EventDescriptor_WhenNoHandlerIsRegistered_Throws()
    {
        await using var provider = CreateProvider();

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(
            () => MessageDispatchDescriptorFactory.CreateEvent<TestEvent>()
                .InvokeHandlersAsync(provider, new TestEvent("value"), CreateMetadata(), CancellationToken.None));

        Assert.Contains(typeof(TestEvent).FullName!, exception.Message);
    }

    [Fact]
    public async Task EventDescriptor_WhenHandlerFails_DoesNotInvokeRemainingHandlers()
    {
        await using var provider = CreateProvider(services => services
            .AddScoped<IEventHandler<TestEvent>, FailingEventHandler>()
            .AddScoped<IEventHandler<TestEvent>, FirstEventHandler>());
        var probe = provider.GetRequiredService<HandlerProbe>();

        await Assert.ThrowsAsync<InvalidOperationException>(
            () => MessageDispatchDescriptorFactory.CreateEvent<TestEvent>()
                .InvokeHandlersAsync(provider, new TestEvent("value"), CreateMetadata(), CancellationToken.None));

        Assert.Equal(nameof(FailingEventHandler), Assert.Single(probe.Calls));
    }

    [Fact]
    public async Task CommandDescriptor_InvokesSingleCommandHandlerWithMessageMetadataAndToken()
    {
        await using var provider = CreateProvider(services => services
            .AddScoped<ICommandHandler<TestCommand>, FirstCommandHandler>());
        var probe = provider.GetRequiredService<HandlerProbe>();
        var message = new TestCommand("value");
        var metadata = CreateMetadata();
        using var cancellation = new CancellationTokenSource();

        await MessageDispatchDescriptorFactory.CreateCommand<TestCommand>()
            .InvokeHandlersAsync(provider, message, metadata, cancellation.Token);

        Assert.Equal(nameof(FirstCommandHandler), Assert.Single(probe.Calls));
        Assert.Same(message, Assert.Single(probe.Messages));
        Assert.Same(metadata, Assert.Single(probe.Metadata));
        Assert.Equal(cancellation.Token, Assert.Single(probe.Tokens));
    }

    [Fact]
    public async Task CommandDescriptor_WhenNoHandlerIsRegistered_Throws()
    {
        await using var provider = CreateProvider();

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(
            () => MessageDispatchDescriptorFactory.CreateCommand<TestCommand>()
                .InvokeHandlersAsync(provider, new TestCommand("value"), CreateMetadata(), CancellationToken.None));

        Assert.Contains(typeof(TestCommand).FullName!, exception.Message);
    }

    [Fact]
    public async Task CommandDescriptor_WhenMultipleHandlersAreRegistered_ThrowsWithoutInvokingHandlers()
    {
        await using var provider = CreateProvider(services => services
            .AddScoped<ICommandHandler<TestCommand>, FirstCommandHandler>()
            .AddScoped<ICommandHandler<TestCommand>, SecondCommandHandler>());
        var probe = provider.GetRequiredService<HandlerProbe>();

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(
            () => MessageDispatchDescriptorFactory.CreateCommand<TestCommand>()
                .InvokeHandlersAsync(provider, new TestCommand("value"), CreateMetadata(), CancellationToken.None));

        Assert.Contains(typeof(TestCommand).FullName!, exception.Message);
        Assert.Empty(probe.Calls);
    }

    [Fact]
    public void Create_WhenMessageTypeHasNoContract_ThrowsUnwrappedException()
    {
        var exception = Assert.Throws<InvalidOperationException>(
            () => MessageDispatchDescriptorFactory.Create(typeof(EventWithoutContract)));

        Assert.Contains(nameof(MessageContractAttribute), exception.Message);
    }

    [Fact]
    public void CreateEvent_WhenMessageTypeHasNoContract_Throws()
    {
        var exception = Assert.Throws<InvalidOperationException>(
            () => MessageDispatchDescriptorFactory.CreateEvent<EventWithoutContract>());

        Assert.Contains(nameof(MessageContractAttribute), exception.Message);
    }

    [Fact]
    public void Create_WhenMessageTypeIsBothEventAndCommand_Throws()
    {
        var exception = Assert.Throws<InvalidOperationException>(
            () => MessageDispatchDescriptorFactory.Create(typeof(AmbiguousMessage)));

        Assert.Contains("exactly one", exception.Message);
    }

    [Fact]
    public void Create_WhenMessageTypeIsNull_ThrowsArgumentNullException()
    {
        Assert.Throws<ArgumentNullException>("messageType", () =>
            MessageDispatchDescriptorFactory.Create(null!));
    }

    private static ServiceProvider CreateProvider(Action<IServiceCollection>? configure = null)
    {
        var services = new ServiceCollection();
        services.AddSingleton<HandlerProbe>();
        configure?.Invoke(services);

        return services.BuildServiceProvider();
    }

    private static MessageMetadata CreateMetadata()
    {
        return new MessageMetadata(Guid.NewGuid(), DateTimeOffset.UtcNow);
    }

    private sealed record EventWithoutContract : IEvent;

    [MessageContract("invalid", "ambiguous")]
    private sealed record AmbiguousMessage : IEvent, ICommand;

    private sealed class FailingEventHandler(HandlerProbe probe) : IEventHandler<TestEvent>
    {
        public Task HandleAsync(TestEvent message, MessageMetadata metadata, CancellationToken cancellationToken)
        {
            probe.Calls.Add(nameof(FailingEventHandler));
            return Task.FromException(new InvalidOperationException("handler failed"));
        }
    }
}