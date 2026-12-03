using System.Text.Json.Nodes;
using Asyncomnia.Messaging.Sagas.StateMachine;

namespace Asyncomnia.Messaging.Sagas.Persistence.Definitions;

public record SagaInstanceSnapshot(string CurrentState, JsonObject Data);

public interface ISagaUpcaster<TSagaInstance> where TSagaInstance : AsyncomniaSagaInstance
{
    int FromVersion { get; }

    SagaInstanceSnapshot Upcast(SagaInstanceSnapshot snapshot);
}
