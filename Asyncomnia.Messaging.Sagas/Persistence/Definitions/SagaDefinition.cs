using Asyncomnia.Messaging.Sagas.StateMachine;

namespace Asyncomnia.Messaging.Sagas.Persistence.Definitions;

public interface ISagaDefinition
{
    string SagaName { get; }
    int DataVersion { get; }
}

public interface ISagaDefinition<TSagaInstance> : ISagaDefinition where TSagaInstance : AsyncomniaSagaInstance
{
    SagaInstanceSnapshot Upcast(SagaInstanceSnapshot snapshot, int storedVersion);
}

internal sealed class SagaDefinition<TSagaInstance> : ISagaDefinition<TSagaInstance> where TSagaInstance : AsyncomniaSagaInstance
{
    private readonly IReadOnlyList<ISagaUpcaster<TSagaInstance>> _upcasters;

    public string SagaName { get; }
    public int DataVersion { get; }

    internal IReadOnlyList<ISagaUpcaster<TSagaInstance>> Upcasters => _upcasters;

    public SagaDefinition(string sagaName, int dataVersion, IEnumerable<ISagaUpcaster<TSagaInstance>> upcasters)
    {
        SagaName = sagaName;
        DataVersion = dataVersion;

        _upcasters = upcasters.ToList();
    }

    public SagaInstanceSnapshot Upcast(SagaInstanceSnapshot snapshot, int storedVersion)
    {
        if (storedVersion > DataVersion)
        {
            throw new InvalidOperationException($"Saga '{SagaName}' snapshot version '{storedVersion}' is newer than supported version '{DataVersion}'.");
        }

        for (var version = storedVersion; version < DataVersion; version++)
        {
            var upcaster = _upcasters.SingleOrDefault(x => x.FromVersion == version);

            if (upcaster is null)
            {
                throw new InvalidOperationException($"Saga '{SagaName}' does not contain an upcaster for version '{version}'.");
            }

            snapshot = upcaster.Upcast(snapshot)
                ?? throw new InvalidOperationException($"Saga '{SagaName}' upcaster for version '{version}' returned null.");
        }

        return snapshot;
    }
}