using System.Text.Json.Nodes;

namespace Asyncomnia.Messaging.Sagas;

public record SagaInstanceSnapshot(string CurrentState, JsonObject Data);
