namespace Asyncomnia.Messaging.Sagas.StateMachine.Context;

public sealed class SagaContext<TSagaInstance, TMessage> : BaseSagaContext<TSagaInstance>
    where TSagaInstance : AsyncomniaSagaInstance
    where TMessage: class, IMessage
{
    public TMessage Message { get; }

    internal SagaContext(TMessage message, 
        TSagaInstance state, CancellationToken cancellationToken, IServiceProvider serviceProvider)
        : base(state, cancellationToken, serviceProvider)
    {
        ArgumentNullException.ThrowIfNull(message);

        Message = message;
    }
}