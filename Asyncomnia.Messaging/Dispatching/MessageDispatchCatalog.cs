using System.Collections.Frozen;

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

        var duplicatedContract = registrations
            .GroupBy(descriptor => descriptor.Contract.Id, StringComparer.Ordinal)
            .FirstOrDefault(group => group.Count() > 1);

        if (duplicatedContract is not null)
        {
            throw new InvalidOperationException(
                $"Message contract '{duplicatedContract.Key}' is declared by more than one message type: " +
                string.Join(", ", duplicatedContract.Select(descriptor => descriptor.MessageType.FullName)));
        }

        MessageTypes = registrations.Select(descriptor => descriptor.MessageType).ToArray();

        _descriptors = registrations.ToFrozenDictionary(
            descriptor => descriptor.Contract.Id,
            StringComparer.Ordinal);
    }

    public bool TryGet(string contractType, out MessageDispatchDescriptor? descriptor)
    {
        ArgumentNullException.ThrowIfNull(contractType);
        return _descriptors.TryGetValue(contractType, out descriptor);
    }
}