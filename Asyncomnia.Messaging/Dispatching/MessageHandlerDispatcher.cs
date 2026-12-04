using Asyncomnia.Messaging.Handlers;
using Asyncomnia.Messaging.Retry;
using Microsoft.Extensions.DependencyInjection;

namespace Asyncomnia.Messaging.Dispatching;

public interface IMessageHandlerDispatcher
{
    Task DispatchEventAsync<TEvent>(MessageEnvelope<TEvent> envelope, CancellationToken ct = default)
        where TEvent : class, IEvent;

    Task DispatchCommandAsync<TCommand>(MessageEnvelope<TCommand> envelope, CancellationToken ct = default)
        where TCommand : class, ICommand;
}

internal sealed class MessageHandlerDispatcher(IServiceProvider serviceProvider, IInMemoryRetryExecutor retryExecutor) : IMessageHandlerDispatcher
{
    public async Task DispatchEventAsync<TEvent>(MessageEnvelope<TEvent> envelope, CancellationToken ct = default)
        where TEvent: class, IEvent
    {
        ArgumentNullException.ThrowIfNull(envelope, nameof(envelope));

        var handlers = serviceProvider.GetServices<IEventHandler<TEvent>>().ToArray();

        if (handlers.Length == 0)
        {
            throw new InvalidOperationException($"No event handler is registered for '{typeof(TEvent).FullName}'");
        }

        foreach (var handler in handlers)
        {
            await retryExecutor.ExecuteAsync(envelope, handler.GetType(),
                retryToken => handler.HandleAsync(envelope.Message, envelope.Metadata, retryToken), ct);
        }
    }

    public async Task DispatchCommandAsync<TCommand>(MessageEnvelope<TCommand> envelope, CancellationToken ct = default)
        where TCommand: class, ICommand
    {
        ArgumentNullException.ThrowIfNull(envelope, nameof(envelope));

        var handlers = serviceProvider.GetServices<ICommandHandler<TCommand>>().ToArray();

        if (handlers.Length == 0)
        {
            throw new InvalidOperationException($"No command handlers is registered for '{typeof(TCommand).FullName}'");
        }

        if (handlers.Length > 1)
        {
            throw new InvalidOperationException($"More than one command handler is registered for '{typeof(TCommand).FullName}'");
        }

        await retryExecutor.ExecuteAsync(envelope, handlers[0].GetType(),
            retryToken => handlers[0].HandleAsync(envelope.Message, envelope.Metadata, retryToken), ct);
    }
}