namespace Asyncomnia.Messaging.Sagas;

internal readonly record struct CompositeBehaviorKey(string State, CompositeEvent Event);