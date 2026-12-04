using System.Text.Json.Nodes;

namespace Asyncomnia.Messaging.Sagas;

public record SagaInstanceSnapshot(string CurrentState, JsonObject Data);

public interface ISagaUpcaster<TSagaInstance> where TSagaInstance : AsyncomniaSagaInstance
{
    int FromVersion { get; }

    SagaInstanceSnapshot Upcast(SagaInstanceSnapshot snapshot);
}
