namespace Asyncomnia.Messaging.Sagas;

internal readonly record struct BehaviorKey(string StateName, Type MessageType);