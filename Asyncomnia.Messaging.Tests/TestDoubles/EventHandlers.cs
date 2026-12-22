using Asyncomnia.Messaging.Handlers;

namespace Asyncomnia.Messaging.Tests.TestDoubles;

internal sealed class FirstEventHandler(HandlerProbe probe) : IEventHandler<TestEvent>
{
    private readonly Guid instanceId = Guid.NewGuid();

    public Task HandleAsync(TestEvent message, MessageMetadata metadata, CancellationToken cancellationToken)
    {
        probe.Calls.Add(nameof(FirstEventHandler));
        probe.HandlerInstances.Add(instanceId);
        probe.Messages.Add(message);
        probe.Metadata.Add(metadata);
        probe.Tokens.Add(cancellationToken);

        return Task.CompletedTask;
    }
}

internal sealed class SecondEventHandler(HandlerProbe probe) : IEventHandler<TestEvent>
{
    private readonly Guid instanceId = Guid.NewGuid();

    public Task HandleAsync(TestEvent message, MessageMetadata metadata, CancellationToken cancellationToken)
    {
        probe.Calls.Add(nameof(SecondEventHandler));
        probe.HandlerInstances.Add(instanceId);
        probe.Messages.Add(message);
        probe.Metadata.Add(metadata);
        probe.Tokens.Add(cancellationToken);

        return Task.CompletedTask;
    }
}
