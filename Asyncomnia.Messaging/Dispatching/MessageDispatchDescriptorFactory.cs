using System.Reflection;
using Asyncomnia.Messaging.Contracts;
using Asyncomnia.Messaging.Handlers;
using Microsoft.Extensions.DependencyInjection;

namespace Asyncomnia.Messaging.Dispatching;

internal static class MessageDispatchDescriptorFactory
{
    private static readonly MethodInfo EventFactory =
       typeof(MessageDispatchDescriptorFactory).GetMethod(nameof(CreateEvent))!;

    private static readonly MethodInfo CommandFactory =
        typeof(MessageDispatchDescriptorFactory).GetMethod(nameof(CreateCommand))!;

    public static MessageDispatchDescriptor Create(Type messageType)
    {
        ArgumentNullException.ThrowIfNull(messageType);

        // Resolved before Invoke, so a missing attribute or ambiguous kind is not wrapped in TargetInvocationException
        var contract = MessageContractResolver.Resolve(messageType);
        var factory = contract.Kind == MessageKind.Event ? EventFactory : CommandFactory;

        return (MessageDispatchDescriptor)factory.MakeGenericMethod(messageType).Invoke(null, null)!;
    }

    public static MessageDispatchDescriptor CreateEvent<TEvent>() where TEvent: class, IEvent
    {
        return new MessageDispatchDescriptor(
            typeof(TEvent),
            MessageContractResolver.Resolve(typeof(TEvent)),
            static (serviceProvider, message, metadata, token) =>
            {
                var envelope = new MessageEnvelope<TEvent>((TEvent)message, metadata);
                return InvokeWithFiltersAsync(
                    serviceProvider, 
                    envelope, 
                    () => InvokeEventHandlersAsync(serviceProvider, envelope, token), token);
            });
    }

    public static MessageDispatchDescriptor CreateCommand<TCommand>() where TCommand: class, ICommand
    {
        return new MessageDispatchDescriptor(
            typeof(TCommand),
            MessageContractResolver.Resolve(typeof(TCommand)),
            static (serviceProvider, message, metadata, token) =>
            {
                var envelope = new MessageEnvelope<TCommand>((TCommand)message, metadata);
                return InvokeWithFiltersAsync(
                    serviceProvider,
                    envelope,
                    () => InvokeCommandHandlerAsync(serviceProvider, envelope, token), token);
            });
    }

    private static async Task InvokeEventHandlersAsync<TEvent>(IServiceProvider serviceProvider, MessageEnvelope<TEvent> envelope, CancellationToken token)
        where TEvent : class, IEvent
    {
        var handlers = serviceProvider.GetServices<IEventHandler<TEvent>>().ToArray();

        if (handlers.Length == 0)
        {
            throw new InvalidOperationException($"No event handler is registered for '{typeof(TEvent).FullName}'.");
        }

        foreach (var handler in handlers)
        {
            await handler.HandleAsync(envelope.Message, envelope.Metadata, token);
        }
    }

    private static Task InvokeCommandHandlerAsync<TCommand>(IServiceProvider serviceProvider, MessageEnvelope<TCommand> envelope, CancellationToken token)
        where TCommand : class, ICommand
    {
        var handlers = serviceProvider.GetServices<ICommandHandler<TCommand>>().ToArray();

        return handlers.Length switch
        {
            0 => throw new InvalidOperationException($"No command handler is registered for '{typeof(TCommand).FullName}'."),
            > 1 => throw new InvalidOperationException($"More than one command handler is registered for '{typeof(TCommand).FullName}'."),
            _ => handlers[0].HandleAsync(envelope.Message, envelope.Metadata, token)
        };
    }

    private static Task InvokeWithFiltersAsync<TMessage>(IServiceProvider serviceProvider, MessageEnvelope<TMessage> envelope, Func<Task> handlers, CancellationToken token)
        where TMessage: class, IMessage
    {
        var filters = serviceProvider.GetServices<IConsumeFilter<TMessage>>().ToArray();

        var next = handlers;

        // Middleware pattern (build from the end)
        // FilterA Start
        //  .. Filter B Start
        //    .. Filter C Start
        //      .. handlers
        //    .. Filter C End
        //  .. Filter B End
        // FilterA End
        //
        // It's the same as (but built with the loop to support N filters)
        // Func<Task> step2 = () => handlers();
        // Func<Task> step1 = () => validationFilter.InvokeAsync(envelope, step2, token);
        // Func<Task> step0 = () => loggingFilter.InvokeAsync(envelope, step1, token);
        for (var index = filters.Length - 1; index >= 0; index--) 
        {
            var filter = filters[index];
            var current = next;
            next = () => filter.InvokeAsync(envelope, current, token);
        }

        return next();
    }
}