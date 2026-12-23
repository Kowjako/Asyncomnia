using Asyncomnia.Messaging.Sagas.Persistence;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Asyncomnia.Messaging.Sagas.Runtime;

internal sealed class SagaRuntime<TStateMachine, TSagaInstance> 
	where TStateMachine: AsyncomniaStateMachine<TSagaInstance>
	where TSagaInstance: AsyncomniaSagaInstance, new()
{
	private readonly ISagaRepository<TSagaInstance> _sagaRepository;
	private readonly TStateMachine _stateMachine;
	private readonly IServiceProvider _serviceProvider;
    private readonly ILogger<SagaRuntime<TStateMachine, TSagaInstance>> _logger;

    public SagaRuntime(ISagaRepository<TSagaInstance> sagaRepository,
		TStateMachine stateMachine, IServiceProvider serviceProvider, ILogger<SagaRuntime<TStateMachine, TSagaInstance>>? logger = null)
	{
		_sagaRepository = sagaRepository ?? throw new ArgumentNullException(nameof(sagaRepository));
		_stateMachine = stateMachine ?? throw new ArgumentNullException(nameof(stateMachine));
		_serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
        _logger = logger ?? NullLogger<SagaRuntime<TStateMachine, TSagaInstance>>.Instance;
    }

    public async Task HandleAsync(object message, MessageMetadata metadata, CancellationToken token = default)
	{
		ArgumentNullException.ThrowIfNull(message);
		ArgumentNullException.ThrowIfNull(metadata);

        var messageType = message.GetType();

        if (!_stateMachine.TryGetEvent(messageType, out var sagaEvent) || sagaEvent is null)
		{
            throw new InvalidOperationException($"State machine '{typeof(TStateMachine).FullName}' does not define an event for message type '{messageType.FullName}'.");
        }

		var correlationId = sagaEvent.GetCorrelationId(message, metadata);

		var instance = await _sagaRepository.GetForUpdateAsync(correlationId, token);
		if (instance is null)
		{
            if (!HasBehavior(State.Initial.Name, messageType, sagaEvent))
            {
                // The saga was not started yet (messages arrived out of order) or was already removed by retention.
                // The message stays retryable, so it is processed once the starting message creates the saga.
                throw new InvalidOperationException($"Saga instance '{typeof(TSagaInstance).FullName}' with correlation ID '{correlationId}' does not exist and message type '{messageType.FullName}' does not start the saga.");
            }

            instance = await CreateInstanceAsync(correlationId, token);
        }

		var currentStateMachineState = instance.CurrentState;

		var hasMessageBehavior = _stateMachine.TryGetBehavior(currentStateMachineState, message.GetType(), out var behavior);
		var hasCompositeBehavior = _stateMachine.TryGetCompositeBehaviors(currentStateMachineState, sagaEvent, out var compositeEventsBehaviors);
        
		if (!hasMessageBehavior && !hasCompositeBehavior)
        {
            if (currentStateMachineState == State.Final.Name)
            {
                // A finalized saga never changes again; late messages (e.g. a timeout scheduled before completion) are expected.
                // An explicit During(State.Final, ...) behavior still takes precedence over this default.
                _logger.LogInformation(
                    "Saga {SagaType} with correlation ID {CorrelationId} is finalized, message {MessageType} was ignored",
                    typeof(TSagaInstance).Name,
                    correlationId,
                    messageType.Name);

                return;
            }

            throw new InvalidOperationException($"State machine '{typeof(TStateMachine).FullName}' does not define a behavior/composite for message type '{messageType.FullName}' in state '{currentStateMachineState}' for saga instance with correlation ID '{correlationId}'.");
        }

		if (behavior is not null)
		{
            await behavior.ExecuteAsync(instance, message, _serviceProvider, token);
        }

		if (hasCompositeBehavior)
		{
			var compositeBehaviorsToExecute = new List<SagaCompositeBehaviorConfiguration<TSagaInstance>>();
            foreach (var compositeEventBehavior in compositeEventsBehaviors)
            {
                if (compositeEventBehavior.CompositeEvent.TryComplete(instance, sagaEvent))
                {
                    compositeBehaviorsToExecute.Add(compositeEventBehavior.Behavior);
                }
            }

			foreach (var compositeBehavior in compositeBehaviorsToExecute)
			{
				await compositeBehavior.ExecuteAsync(instance, _serviceProvider, token);
			}
        }

        await _sagaRepository.UpdateAsync(instance, token);
    }

    private bool HasBehavior(string state, Type messageType, ISagaEvent sagaEvent)
    {
        return _stateMachine.TryGetBehavior(state, messageType, out _)
            || _stateMachine.TryGetCompositeBehaviors(state, sagaEvent, out _);
    }

    private async Task<TSagaInstance> CreateInstanceAsync(Guid correlationId, CancellationToken token)
    {
        var instance = new TSagaInstance { CorrelationId = correlationId };

        if (await _sagaRepository.TryInsertAsync(instance, token))
        {
            return instance;
        }

        // Another thread inserted the same saga at the same time and won the PK conflict, so load and process it
        return await _sagaRepository.GetForUpdateAsync(correlationId, token)
            ?? throw new InvalidOperationException($"Saga repository reported an insert conflict for saga instance '{typeof(TSagaInstance).FullName}' with correlation ID '{correlationId}', but the instance could not be loaded afterwards.");
    }
}