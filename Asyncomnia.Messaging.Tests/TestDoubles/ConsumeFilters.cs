using Asyncomnia.Messaging.Handlers;

namespace Asyncomnia.Messaging.Tests.TestDoubles;

internal sealed class OuterConsumeFilter<TMessage>(HandlerProbe probe) : IConsumeFilter<TMessage>
    where TMessage : class, IMessage
{
    public async Task InvokeAsync(MessageEnvelope<TMessage> envelope, Func<Task> next, CancellationToken token)
    {
        probe.Calls.Add("outer:before");
        await next();
        probe.Calls.Add("outer:after");
    }
}

internal sealed class InnerConsumeFilter<TMessage>(HandlerProbe probe) : IConsumeFilter<TMessage>
    where TMessage : class, IMessage
{
    public async Task InvokeAsync(MessageEnvelope<TMessage> envelope, Func<Task> next, CancellationToken token)
    {
        probe.Calls.Add("inner:before");
        await next();
        probe.Calls.Add("inner:after");
    }
}

internal sealed class TestEventConsumeFilter(HandlerProbe probe) : IConsumeFilter<TestEvent>
{
    public async Task InvokeAsync(MessageEnvelope<TestEvent> envelope, Func<Task> next, CancellationToken token)
    {
        probe.Calls.Add("typed:before");
        probe.Messages.Add(envelope.Message);
        probe.Metadata.Add(envelope.Metadata);
        probe.Tokens.Add(token);
        await next();
        probe.Calls.Add("typed:after");
    }
}

internal sealed class ShortCircuitConsumeFilter<TMessage>(HandlerProbe probe) : IConsumeFilter<TMessage>
    where TMessage : class, IMessage
{
    public Task InvokeAsync(MessageEnvelope<TMessage> envelope, Func<Task> next, CancellationToken token)
    {
        probe.Calls.Add("short-circuit");
        return Task.CompletedTask;
    }
}

internal sealed class RejectingConsumeFilter<TMessage>(HandlerProbe probe) : IConsumeFilter<TMessage>
    where TMessage : class, IMessage
{
    public Task InvokeAsync(MessageEnvelope<TMessage> envelope, Func<Task> next, CancellationToken token)
    {
        probe.Calls.Add("rejecting");
        throw new PermanentMessageException("validation failed");
    }
}

internal sealed class EventOnlyConsumeFilter<TEvent>(HandlerProbe probe) : IConsumeFilter<TEvent>
    where TEvent : class, IEvent
{
    public Task InvokeAsync(MessageEnvelope<TEvent> envelope, Func<Task> next, CancellationToken token)
    {
        probe.Calls.Add("event-only");
        return next();
    }
}