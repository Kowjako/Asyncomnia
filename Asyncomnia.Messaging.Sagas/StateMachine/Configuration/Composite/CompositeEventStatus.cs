using System.Text.Json.Serialization;

namespace Asyncomnia.Messaging.Sagas.StateMachine.Configuration.Composite;

public sealed class CompositeEventStatus
{
    [JsonInclude]
    public uint Mask { get; private set; }

    // Returns true only when the mask transitions
    // from incomplete to complete.
    internal bool TryComplete(uint bit, uint completedMask)
    {
        var previousMask = Mask;

        Mask |= bit;

        return previousMask != completedMask && Mask == completedMask;
    }
}