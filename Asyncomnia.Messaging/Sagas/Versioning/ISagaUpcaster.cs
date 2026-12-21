namespace Asyncomnia.Messaging.Sagas;

public interface ISagaUpcaster<TSagaInstance> where TSagaInstance : AsyncomniaSagaInstance
{
    int FromVersion { get; }

    SagaInstanceSnapshot Upcast(SagaInstanceSnapshot snapshot);
}
