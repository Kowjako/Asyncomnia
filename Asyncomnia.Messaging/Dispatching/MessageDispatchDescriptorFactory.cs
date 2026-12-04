using System.Reflection;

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

        var isEvent = typeof(IEvent).IsAssignableFrom(messageType);
        var isCommand = typeof(ICommand).IsAssignableFrom(messageType);

        if (isEvent == isCommand)
        {
            throw new InvalidOperationException($"Message type '{messageType.FullName}' must implement exactly one of IEvent or ICommand.");
        }

        var factory = isEvent ? EventFactory : CommandFactory;

        return factory.MakeGenericMethod(messageType).Invoke(null, null)
            as MessageDispatchDescriptor
            ?? throw new InvalidOperationException($"Could not create a dispatch descriptor for '{messageType.FullName}'.");
    }

    public static MessageDispatchDescriptor CreateEvent<TEvent>() where TEvent: class, IEvent
    {
        return new MessageDispatchDescriptor(typeof(TEvent), static (pipe, ctx, token) => 
            pipe.HandleEventAsync<TEvent>(ctx, token));
    }

    public static MessageDispatchDescriptor CreateCommand<TCommand>() where TCommand: class, ICommand
    {
        return new MessageDispatchDescriptor(typeof(TCommand), static (pipe, ctx, token) =>
            pipe.HandleCommandAsync<TCommand>(ctx, token));
    }
}