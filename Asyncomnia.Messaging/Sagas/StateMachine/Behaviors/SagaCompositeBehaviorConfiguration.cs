namespace Asyncomnia.Messaging.Sagas;

// Behavior for composite event (fork-join of several saga events)
public sealed class SagaCompositeBehaviorConfiguration<TSagaInstance>
    : SagaBehaviorConfigurationBase<TSagaInstance, CompositeSagaContext<TSagaInstance>, SagaCompositeBehaviorConfiguration<TSagaInstance>>
    where TSagaInstance : AsyncomniaSagaInstance
{
    private readonly CompositeEvent<TSagaInstance> _linkedEvent;

    internal CompositeEvent<TSagaInstance> LinkedEvent => _linkedEvent;

    internal SagaCompositeBehaviorConfiguration(CompositeEvent<TSagaInstance> linkedEvent, IReadOnlyList<State> registeredStates)
        : base(registeredStates)
    {
        ArgumentNullException.ThrowIfNull(linkedEvent);
        _linkedEvent = linkedEvent;
    }

    private protected override SagaCompositeBehaviorConfiguration<TSagaInstance> CreateActionBuilder()
    {
        return new SagaCompositeBehaviorConfiguration<TSagaInstance>(_linkedEvent, RegisteredStates);
    }

    internal ValueTask ExecuteAsync(TSagaInstance body, IServiceProvider serviceProvider, CancellationToken token)
    {
        ArgumentNullException.ThrowIfNull(body);

        return ExecuteActivitiesAsync(new CompositeSagaContext<TSagaInstance>(body, token, serviceProvider));
    }
}