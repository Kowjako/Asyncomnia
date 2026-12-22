using System.Collections.Concurrent;
using System.Reflection;

namespace Asyncomnia.Messaging.Contracts;

internal static class MessageContractResolver
{
    private static readonly ConcurrentDictionary<Type, MessageContract> Contracts = new();

    public static MessageContract Resolve(Type messageType)
    {
        ArgumentNullException.ThrowIfNull(messageType);
        return Contracts.GetOrAdd(messageType, Create);
    }

    private static MessageContract Create(Type messageType)
    {
        var attribute = messageType.GetCustomAttribute<MessageContractAttribute>()
            ?? throw new InvalidOperationException($"Message type '{messageType.FullName}' must define {nameof(MessageContractAttribute)} with a stable group and name.");

        var isEvent = typeof(IEvent).IsAssignableFrom(messageType);
        var isCommand = typeof(ICommand).IsAssignableFrom(messageType);

        if (isEvent == isCommand)
        {
            throw new InvalidOperationException($"Message type '{messageType.FullName}' must implement exactly one of IEvent or ICommand.");
        }

        return new MessageContract(isEvent ? MessageKind.Event : MessageKind.Command, attribute.Group, attribute.Name);
    }
}