using System.Collections.Frozen;
using Asyncomnia.Messaging.Internal;

namespace Asyncomnia.Messaging.Dispatching;

internal interface IMessageDispatchCatalog
{
    IReadOnlyCollection<Type> MessageTypes { get; }

    bool TryGet(string contractType, out MessageDispatchDescriptor? descriptor);
}

internal sealed class MessageDispatchCatalog : IMessageDispatchCatalog
{
    private readonly FrozenDictionary<string, MessageDispatchDescriptor> _descriptors;

    public IReadOnlyCollection<Type> MessageTypes { get; }

    public MessageDispatchCatalog(IEnumerable<MessageDispatchDescriptor> descriptors)
    {
        ArgumentNullException.ThrowIfNull(descriptors);

        var registrations = descriptors.ToArray();

        MessageTypes = registrations
            .Select(descriptor => descriptor.MessageType)
            .Distinct()
            .ToArray();

        _descriptors = registrations.ToFrozenDictionary(
            descriptor => ClrMessageTypeResolver.GetContractType(descriptor.MessageType),
            StringComparer.Ordinal);
    }

    public bool TryGet(string contractType, out MessageDispatchDescriptor? descriptor)
    {
        ArgumentNullException.ThrowIfNull(contractType);
        return _descriptors.TryGetValue(contractType, out descriptor);
    }
}