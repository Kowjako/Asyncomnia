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
            static async (serviceProvider, message, metadata, token) =>
            {
                var handlers = serviceProvider.GetServices<IEventHandler<TEvent>>().ToArray();

                if (handlers.Length == 0)
                {
                    throw new InvalidOperationException($"No event handler is registered for '{typeof(TEvent).FullName}'.");
                }

                foreach (var handler in handlers)
                {
                    await handler.HandleAsync((TEvent)message, metadata, token);
                }
            });
    }

    public static MessageDispatchDescriptor CreateCommand<TCommand>() where TCommand: class, ICommand
    {
        return new MessageDispatchDescriptor(
            typeof(TCommand),
            MessageContractResolver.Resolve(typeof(TCommand)),
            static (serviceProvider, message, metadata, token) =>
            {
                var handlers = serviceProvider.GetServices<ICommandHandler<TCommand>>().ToArray();

                return handlers.Length switch
                {
                    0 => throw new InvalidOperationException($"No command handler is registered for '{typeof(TCommand).FullName}'."),
                    > 1 => throw new InvalidOperationException($"More than one command handler is registered for '{typeof(TCommand).FullName}'."),
                    _ => handlers[0].HandleAsync((TCommand)message, metadata, token)
                };
            });
    }
}