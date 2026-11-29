namespace Asyncomnia.Messaging.Sagas.StateMachine.Context;

public sealed class CompositeSagaContext<TSagaInstance> : BaseSagaContext<TSagaInstance> 
    where TSagaInstance : AsyncomniaSagaInstance
{
    internal CompositeSagaContext(TSagaInstance state, CancellationToken cancellationToken, 
        IServiceProvider serviceProvider) : base(state, cancellationToken, serviceProvider)
    {
    }
}