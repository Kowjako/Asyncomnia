using Asyncomnia.Messaging.Sagas.StateMachine;

namespace Asyncomnia.Messaging.Sagas.Persistence.Definitions;

internal interface ISagaDefinition
{
    string SagaName { get; }
    int DataVersion { get; }
}

internal sealed record SagaDefinition<TSagaInstance>(string SagaName, int DataVersion = 1) : ISagaDefinition 
    where TSagaInstance : AsyncomniaSagaInstance;