using Asyncomnia.Messaging.Handlers;

namespace Asyncomnia.Messaging.Tests.TestDoubles;

internal sealed class FirstCommandHandler(HandlerProbe probe) : ICommandHandler<TestCommand>
{
    public Task HandleAsync(TestCommand message, MessageMetadata metadata, CancellationToken cancellationToken)
    {
        probe.Calls.Add(nameof(FirstCommandHandler));
        probe.Messages.Add(message);
        probe.Metadata.Add(metadata);
        probe.Tokens.Add(cancellationToken);

        return Task.CompletedTask;
    }
}

internal sealed class SecondCommandHandler(HandlerProbe probe) : ICommandHandler<TestCommand>
{
    public Task HandleAsync(TestCommand message, MessageMetadata metadata, CancellationToken cancellationToken)
    {
        probe.Calls.Add(nameof(SecondCommandHandler));
        probe.Messages.Add(message);
        probe.Metadata.Add(metadata);
        probe.Tokens.Add(cancellationToken);

        return Task.CompletedTask;
    }
}
