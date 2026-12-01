using Asyncomnia.Messaging.Sagas.StateMachine.Configuration.Composite;

namespace Asyncomnia.Messaging.Sagas.StateMachine.Behavior;

internal readonly record struct CompositeBehaviorKey(string State, CompositeEvent Event);