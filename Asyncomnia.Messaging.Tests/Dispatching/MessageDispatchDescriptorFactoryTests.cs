using Asyncomnia.Messaging.Dispatching;
using Asyncomnia.Messaging.Inbound;
using Asyncomnia.Messaging.Tests.TestDoubles;

namespace Asyncomnia.Messaging.Tests.Dispatching;

public sealed class MessageDispatchDescriptorFactoryTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task EventDescriptor_DispatchesContextThroughTypedEventPipelineMethod(bool useRuntimeType)
    {
        var message = new TestEvent("event");
        var context = CreateContext(message);
        var pipeline = new RecordingInboundMessagePipeline();
        var descriptor = useRuntimeType
            ? MessageDispatchDescriptorFactory.Create(message.GetType())
            : MessageDispatchDescriptorFactory.CreateEvent<TestEvent>();

        await descriptor.DispatchAsync(pipeline, context, CancellationToken.None);

        Assert.Equal(typeof(TestEvent), descriptor.MessageType);
        Assert.Equal(typeof(TestEvent), pipeline.EventMessageType);
        Assert.Same(context, pipeline.EventContext);
        Assert.Null(pipeline.CommandContext);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task CommandDescriptor_DispatchesContextThroughTypedCommandPipelineMethod(bool useRuntimeType)
    {
        var message = new TestCommand("command");
        var context = CreateContext(message);
        var pipeline = new RecordingInboundMessagePipeline();
        var descriptor = useRuntimeType
            ? MessageDispatchDescriptorFactory.Create(message.GetType())
            : MessageDispatchDescriptorFactory.CreateCommand<TestCommand>();

        await descriptor.DispatchAsync(pipeline, context, CancellationToken.None);

        Assert.Equal(typeof(TestCommand), descriptor.MessageType);
        Assert.Equal(typeof(TestCommand), pipeline.CommandMessageType);
        Assert.Same(context, pipeline.CommandContext);
        Assert.Null(pipeline.EventContext);
    }

    [Theory]
    [InlineData(typeof(string))]
    [InlineData(typeof(AmbiguousMessage))]
    public void Create_RequiresExactlyOneMessageContract(Type messageType)
    {
        var exception = Assert.Throws<InvalidOperationException>(() =>
            MessageDispatchDescriptorFactory.Create(messageType));

        Assert.Contains(messageType.FullName!, exception.Message);
        Assert.Contains("exactly one", exception.Message);
    }

    [Fact]
    public void Create_WhenMessageTypeIsNull_ThrowsArgumentNullException()
    {
        Assert.Throws<ArgumentNullException>("messageType", () =>
            MessageDispatchDescriptorFactory.Create(null!));
    }

    private sealed record AmbiguousMessage : IEvent, ICommand;

    private static InboundMessageContext CreateContext(IMessage message)
    {
        return new InboundMessageContext(
            "tests/subscription",
            message.GetType().AssemblyQualifiedName!,
            message,
            new MessageMetadata(Guid.NewGuid(), DateTimeOffset.UtcNow));
    }

    private sealed class RecordingInboundMessagePipeline : IInboundMessagePipeline
    {
        public Type? EventMessageType { get; private set; }

        public InboundMessageContext? EventContext { get; private set; }

        public Type? CommandMessageType { get; private set; }

        public InboundMessageContext? CommandContext { get; private set; }

        public Task HandleEventAsync<TEvent>(
            InboundMessageContext context,
            CancellationToken token = default)
            where TEvent : class, IEvent
        {
            EventMessageType = typeof(TEvent);
            EventContext = context;
            return Task.CompletedTask;
        }

        public Task HandleCommandAsync<TCommand>(
            InboundMessageContext context,
            CancellationToken token = default)
            where TCommand : class, ICommand
        {
            CommandMessageType = typeof(TCommand);
            CommandContext = context;
            return Task.CompletedTask;
        }
    }
}
