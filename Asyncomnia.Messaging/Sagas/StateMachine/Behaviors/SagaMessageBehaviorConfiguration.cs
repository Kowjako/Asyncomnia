namespace Asyncomnia.Messaging.Sagas;

// Behavior bound to a single message type (When/Ignore), looked up by [state + message type] -> sagaMessageBehaviorConfiguration
internal interface ISagaMessageBehaviorConfiguration<TSagaInstance> where TSagaInstance : AsyncomniaSagaInstance
{
    Type MessageType { get; }

    ValueTask ExecuteAsync(TSagaInstance body, object message, IServiceProvider serviceProvider, CancellationToken token);
}

// Behavior for specific broker message (IEvent/ICommand)
public sealed class SagaMessageBehaviorConfiguration<TSagaInstance, TMessage>
    : SagaBehaviorConfigurationBase<TSagaInstance, SagaContext<TSagaInstance, TMessage>, SagaMessageBehaviorConfiguration<TSagaInstance, TMessage>>,
      ISagaMessageBehaviorConfiguration<TSagaInstance> where TSagaInstance : AsyncomniaSagaInstance
                                                       where TMessage : class, IMessage
{
    internal SagaMessageBehaviorConfiguration(IReadOnlyList<State> registeredStates) : base(registeredStates)
    {
    }

    public Type MessageType => typeof(TMessage);

    private protected override SagaMessageBehaviorConfiguration<TSagaInstance, TMessage> CreateActionBuilder()
    {
        return new SagaMessageBehaviorConfiguration<TSagaInstance, TMessage>(RegisteredStates);
    }

    // we need this type of method implementation,
    // because C# requires all interface implementations to be public, but we cant make ExecuteAsync
    // above public (we dont want to expose it), so we need this kind of implementation
    // which will be accessible only by referencing this interface which is internal 
    ValueTask ISagaMessageBehaviorConfiguration<TSagaInstance>.ExecuteAsync(TSagaInstance body, object message, IServiceProvider serviceProvider, CancellationToken token)
    {
        ArgumentNullException.ThrowIfNull(body);
        ArgumentNullException.ThrowIfNull(message);

        if (message is not TMessage typedMessage)
        {
            throw new ArgumentException(
                $"Behavior for message type '{typeof(TMessage).FullName}' cannot execute a message of type '{message.GetType().FullName}'.", nameof(message));
        }

        return ExecuteActivitiesAsync(new SagaContext<TSagaInstance, TMessage>(typedMessage, body, token, serviceProvider));
    }
}