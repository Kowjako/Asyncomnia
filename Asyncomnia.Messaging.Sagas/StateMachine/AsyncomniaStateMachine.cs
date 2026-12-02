using Asyncomnia.Messaging.Sagas.StateMachine.Behavior;
using Asyncomnia.Messaging.Sagas.StateMachine.Configuration;
using Asyncomnia.Messaging.Sagas.StateMachine.Configuration.Composite;

namespace Asyncomnia.Messaging.Sagas.StateMachine;

public abstract class AsyncomniaStateMachine<TSagaInstance> where TSagaInstance : AsyncomniaSagaInstance
{
    // defined states
    private readonly Dictionary<string, State> _states = new();

    // defined events
    private readonly Dictionary<Type, ISagaEvent> _events = new();
    private readonly List<CompositeEvent<TSagaInstance>> _compositeEvents = new();

    // behaviors
    private readonly Dictionary<BehaviorKey, SagaMessageBehaviorConfiguration<TSagaInstance>> _behaviors = new();
    private readonly Dictionary<CompositeBehaviorKey, SagaCompositeBehaviorConfiguration<TSagaInstance>> _compositeBehaviors = new();

    public IReadOnlyList<State> States => _states.Values.ToArray();
    public IReadOnlyList<Type> MessageTypes => _events.Keys.ToArray();

    protected AsyncomniaStateMachine()
    {
        RegisterState(Configuration.State.Initial);
        RegisterState(Configuration.State.Final);
    }

    protected State State(string name)
    {
        var state = new State(name);
        RegisterState(state);
        return state;
    }

    protected CompositeEvent CompositeEvent(Func<TSagaInstance, CompositeEventStatus> statusSelector, params ISagaEvent[] @events)
    {
        ArgumentNullException.ThrowIfNull(statusSelector);

        if (@events == null || @events.Length < 2)
        {
            throw new ArgumentException("CompositeEvent requires at least 2 events", nameof(events));
        }

        if (@events.Any(x => x is null))
        {
            throw new ArgumentException("CompositeEvent cannot contain null events", nameof(events));
        }

        if (@events.DistinctBy(x => x.Type).Count() != @events.Length)
        {
            throw new ArgumentException("CompositeEvent cannot contain duplicated events", nameof(events));
        }

        if (events.Length > 32)
        {
            throw new ArgumentOutOfRangeException(nameof(events), "CompositeEvent supports at most 32 events.");
        }

        foreach (var @event in @events)
        {
            var declaredType = @event.Type;

            if (!_events.TryGetValue(declaredType, out var existingStateMachineEvent) || !ReferenceEquals(existingStateMachineEvent, @event))
            {
                throw new ArgumentException($"Event type: {@event.Type.Name} does not belong to current state machine", nameof(@event));
            }
        }

        var compositeEvent = new CompositeEvent<TSagaInstance>(statusSelector, @events);
        _compositeEvents.Add(compositeEvent);
        return compositeEvent;
    }

    protected SagaEvent<TMessage> Event<TMessage>(Action<SagaEventConfiguration<TMessage>> configuration) where TMessage: class, IMessage
    {
        ArgumentNullException.ThrowIfNull(configuration);

        var eventType = typeof(TMessage);

        if (_events.ContainsKey(eventType))
        {
            throw new InvalidOperationException(
                $"State machine '{GetType().FullName}' already contains an event for message type '{eventType.FullName}'.");
        }

        var sagaEventConfiguration = new SagaEventConfiguration<TMessage>();
        configuration(sagaEventConfiguration);

        var sagaEvent = sagaEventConfiguration.Build();

        _events[eventType] = sagaEvent;

        return sagaEvent;
    }

    protected void Initially(params SagaBehaviorConfiguration<TSagaInstance>[] behaviors)
    {
       RegisterBehaviors(Configuration.State.Initial, behaviors);
    }

    protected void During(State state, params SagaBehaviorConfiguration<TSagaInstance>[] behaviors)
    {
        ArgumentNullException.ThrowIfNull(state);

        if (!_states.ContainsKey(state.Name))
        {
            throw new InvalidOperationException(
                $"State '{state.Name}' is not registered in state machine '{GetType().FullName}'. Register the state before configuring its behaviors.");
        }

        RegisterBehaviors(state, behaviors);
    }

    protected SagaBehaviorConfiguration<TSagaInstance, TMessage> When<TMessage>(SagaEvent<TMessage> @event) where TMessage : class, IMessage
    {
        ArgumentNullException.ThrowIfNull(@event);

        if (!_events.ContainsKey(typeof(TMessage)))
        {
            throw new InvalidOperationException(
                $"Event for message type '{typeof(TMessage).FullName}' is not registered in state machine '{GetType().FullName}'.");
        }

        if (!ReferenceEquals(@event, _events[typeof(TMessage)]))
        {
            throw new InvalidOperationException(
                $"The provided event for message type '{typeof(TMessage).FullName}' does not belong to state machine '{GetType().FullName}'.");
        }

        return new SagaBehaviorConfiguration<TSagaInstance, TMessage>(@event, States);
    }

    protected SagaCompositeBehaviorConfiguration<TSagaInstance> When(CompositeEvent @event)
    {
        ArgumentNullException.ThrowIfNull(@event);

        if (@event is not CompositeEvent<TSagaInstance> compositeEvent)
        {
            throw new ArgumentException($"Composite event {@event.GetType()} is not a composite event for this saga", nameof(@event));
        }

        if (!_compositeEvents.Any(x => ReferenceEquals(x, compositeEvent)))
        {
            throw new InvalidOperationException(
                $"Composite event for message type '{@event.GetType()}' is not registered in state machine '{GetType().FullName}'.");
        }

        return new SagaCompositeBehaviorConfiguration<TSagaInstance>(compositeEvent, States);
    }

    protected SagaBehaviorConfiguration<TSagaInstance> Ignore<TMessage>(SagaEvent<TMessage> @event) where TMessage: class, IMessage
    {
        ArgumentNullException.ThrowIfNull(@event);

        if (!_events.ContainsKey(typeof(TMessage)))
        {
            throw new InvalidOperationException(
                $"Event for message type '{typeof(TMessage).FullName}' is not registered in state machine '{GetType().FullName}'.");
        }

        if (!ReferenceEquals(@event, _events[typeof(TMessage)]))
        {
            throw new InvalidOperationException(
                $"The provided event for message type '{typeof(TMessage).FullName}' does not belong to state machine '{GetType().FullName}'.");
        }

        return new SagaBehaviorEmptyConfiguration<TSagaInstance, TMessage>();
    }

    internal bool TryGetBehavior(string currentState, Type messageType, out SagaMessageBehaviorConfiguration<TSagaInstance>? behavior)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(currentState);
        ArgumentNullException.ThrowIfNull(messageType);

        var behaviorKey = new BehaviorKey(currentState, messageType);

        return _behaviors.TryGetValue(behaviorKey, out behavior);
    }

    internal bool TryGetEvent(Type messageType, out ISagaEvent? sagaEvent)
    {
        ArgumentNullException.ThrowIfNull(messageType);

        return _events.TryGetValue(messageType, out sagaEvent);
    }

    internal bool TryGetCompositeBehaviors(string currentState, ISagaEvent @event,
        out IReadOnlyList<(CompositeEvent<TSagaInstance> CompositeEvent, SagaCompositeBehaviorConfiguration<TSagaInstance> Behavior)> compositeEvents)
    {
        // We can have in the same state few composits which contains same event,
        // so we need to return list of composite + behavior not just single item
        //
        // As example:
        // CustomerReady = CompositeEvent(x => x.CustomerReadyStatus, CustomerLoaded, AddressLoaded);
        // CheckoutReady = CompositeEvent(x => x.CheckoutReadyStatus, CustomerLoaded, PaymentLoaded);
        //
        // During(GatheringInfo,
        //  When(CustomerLoaded)
        //      .Then(...),
        //  When(CustomerReady)
        //      .Then(...),
        //  When(CheckoutReady)
        //      .Then(...));
        //
        // So during GatheringInfo if we get CustomerLoaded we need to set mask bit for two composite events

        ArgumentException.ThrowIfNullOrWhiteSpace(currentState);
        ArgumentNullException.ThrowIfNull(@event);

        var outputList = new List<(CompositeEvent<TSagaInstance>, SagaCompositeBehaviorConfiguration<TSagaInstance>)>();

        var matchedComposites = _compositeEvents.Where(x => x.ContainsEvent(@event)).ToList();

        if (matchedComposites.Count is 0)
        {
            compositeEvents = outputList;
            return false;
        }

        foreach (var composite in matchedComposites)
        {
            var compositeKey = new CompositeBehaviorKey(currentState, composite);
            if (_compositeBehaviors.TryGetValue(compositeKey, out var compositeBehavior))
            {
                outputList.Add((composite, compositeBehavior));
            }
        }

        compositeEvents = outputList;
        return compositeEvents.Count > 0;
    }

    private void RegisterState(State state)
    {
        if (_states.TryGetValue(state.Name, out var existingState) && existingState is not null)
        {
            throw new InvalidOperationException(
                $"State machine '{GetType().FullName}' already contains a state named '{state.Name}'.");
        }

        _states[state.Name] = state;
    }

    private void RegisterBehaviors(State state, IEnumerable<SagaBehaviorConfiguration<TSagaInstance>> definitions)
    {
        ArgumentNullException.ThrowIfNull(state);
        ArgumentNullException.ThrowIfNull(definitions);

        if (definitions.Any(x => x is null))
        {
            throw new ArgumentException($"Behavior collection for state '{state.Name}' cannot contain null elements", nameof(definitions));
        }

        foreach (var definition in definitions)
        {
            // Typical events, commands
            if (definition is SagaMessageBehaviorConfiguration<TSagaInstance> messageBehaviorConfiguration)
            {
                // [state + event]: {behavior(list of activities)}
                // So we can have behavior (list of activities) for [Initial + Event1], [Initial + Event2] etc.
                var key = new BehaviorKey(state.Name, messageBehaviorConfiguration.MessageType);

                if (!_behaviors.TryAdd(key, messageBehaviorConfiguration))
                {
                    throw new InvalidOperationException(
                        $"State machine '{GetType().FullName}' already contains a behavior for message type '{messageBehaviorConfiguration.MessageType.FullName}' in state '{state.Name}'.");
                }
            }
            // Composite events
            else if (definition is SagaCompositeBehaviorConfiguration<TSagaInstance> compositeBehaviorConfiguration)
            {
                var key = new CompositeBehaviorKey(state.Name, compositeBehaviorConfiguration.LinkedEvent);
                if (!_compositeBehaviors.TryAdd(key, compositeBehaviorConfiguration))
                {
                    throw new InvalidOperationException(
                        $"State machine '{GetType().FullName}' already contains a behavior for type '{compositeBehaviorConfiguration.LinkedEvent.GetType().Name}' in state '{state.Name}'.");
                }
            }
            else
            {
                throw new InvalidOperationException(
                    $"BehaviorConfiguration should be: {typeof(SagaMessageBehaviorConfiguration<TSagaInstance>)} or {typeof(SagaCompositeBehaviorConfiguration<TSagaInstance>)}");
            }
        }
    }
}
