using System.Collections.Frozen;

namespace Asyncomnia.Messaging.Sagas.StateMachine.Configuration.Composite;

public class CompositeEvent<TSagaInstance> where TSagaInstance : AsyncomniaSagaInstance
{
    private readonly Func<TSagaInstance, CompositeEventStatus> _statusSelector;
    private readonly FrozenDictionary<ISagaEvent, uint> _eventBits;
    private readonly uint _completedMask;

    public CompositeEvent(Func<TSagaInstance, CompositeEventStatus> statusSelector, params ISagaEvent[] @events)
    {
        _statusSelector = statusSelector ?? throw new ArgumentNullException(nameof(statusSelector));

        if (@events == null || @events.Length == 0)
        {
            throw new ArgumentException(nameof(events));
        }

        if (events.Length > 32)
        {
            throw new ArgumentOutOfRangeException(nameof(events), "CompositeEvent supports at most 32 events.");
        }

        // For each event store bit mask, like 1,2,4,8,16 etc.
        _eventBits = events
             .Select((e, idx) => new KeyValuePair<ISagaEvent, uint>(e, 1u << idx))
             .ToFrozenDictionary();

        _completedMask = events.Length == 32 ? uint.MaxValue : (1u << events.Length) - 1;
    }

    internal bool TryComplete(TSagaInstance instance, ISagaEvent @event)
    {
        if (!_eventBits.TryGetValue(@event, out var eventBit))
        {
            throw new InvalidOperationException();
        }

        var status = _statusSelector(instance) 
            ?? throw new InvalidOperationException($"Composite event status cannot be null for saga '{typeof(TSagaInstance).FullName}'");

        return status.TryComplete(eventBit, _completedMask);
    }
}