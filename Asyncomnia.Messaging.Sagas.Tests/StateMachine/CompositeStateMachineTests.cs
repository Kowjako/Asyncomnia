using Asyncomnia.Messaging.Sagas.StateMachine;
using Asyncomnia.Messaging.Sagas.StateMachine.Behavior;
using Asyncomnia.Messaging.Sagas.StateMachine.Configuration;
using Asyncomnia.Messaging.Sagas.StateMachine.Configuration.Composite;
using Asyncomnia.Messaging.Sagas.Tests.TestDoubles;

namespace Asyncomnia.Messaging.Sagas.Tests.StateMachine;

public sealed class CompositeStateMachineTests
{
    [Fact]
    public void CompositeEvent_WhenStatusSelectorIsNull_ThrowsArgumentNullException()
    {
        var machine = new TestStateMachine();
        var (first, second, _) = RegisterEvents(machine);

        var exception = Assert.Throws<ArgumentNullException>(() =>
            machine.ConfigureCompositeEvent(null!, first, second));

        Assert.Equal("statusSelector", exception.ParamName);
    }

    [Fact]
    public void CompositeEvent_WhenLessThanTwoEventsAreProvided_ThrowsArgumentException()
    {
        var machine = new TestStateMachine();
        var (first, _, _) = RegisterEvents(machine);

        var exception = Assert.Throws<ArgumentException>(() =>
            machine.ConfigureCompositeEvent(
                saga => saga.CompositeStatus,
                first));

        Assert.Equal("events", exception.ParamName);
        Assert.Contains("at least 2", exception.Message);
    }

    [Fact]
    public void CompositeEvent_WhenEventsContainNull_ThrowsArgumentException()
    {
        var machine = new TestStateMachine();
        var (first, _, _) = RegisterEvents(machine);

        var exception = Assert.Throws<ArgumentException>(() =>
            machine.ConfigureCompositeEvent(
                saga => saga.CompositeStatus,
                first,
                null!));

        Assert.Equal("events", exception.ParamName);
        Assert.Contains("null", exception.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void CompositeEvent_WhenEventTypeIsDuplicated_ThrowsArgumentException()
    {
        var machine = new TestStateMachine();
        var (first, _, _) = RegisterEvents(machine);

        var exception = Assert.Throws<ArgumentException>(() =>
            machine.ConfigureCompositeEvent(
                saga => saga.CompositeStatus,
                first,
                first));

        Assert.Equal("events", exception.ParamName);
        Assert.Contains("duplicated", exception.Message);
    }

    [Fact]
    public void CompositeEvent_WhenEventBelongsToAnotherMachine_ThrowsArgumentException()
    {
        var machine = new TestStateMachine();
        var (_, localSecond, _) = RegisterEvents(machine);
        var foreignMachine = new TestStateMachine();
        var foreignFirst = foreignMachine.ConfigureEvent<TestEvent>(configuration =>
            configuration.CorrelateById(message => message.SagaId));

        var exception = Assert.Throws<ArgumentException>(() =>
            machine.ConfigureCompositeEvent(
                saga => saga.CompositeStatus,
                foreignFirst,
                localSecond));

        Assert.Contains("does not belong", exception.Message);
    }

    [Fact]
    public void CompositeEvent_DoesNotAddVirtualTriggerToMessageTypes()
    {
        var machine = new TestStateMachine();
        var (first, second, third) = RegisterEvents(machine);

        machine.ConfigureCompositeEvent(
            saga => saga.CompositeStatus,
            first,
            second);

        Assert.Equal(
            [typeof(TestEvent), typeof(SecondTestEvent), typeof(ThirdTestEvent)],
            machine.MessageTypes);
    }

    [Fact]
    public void TryComplete_WhenStatusSelectorReturnsNull_ThrowsInvalidOperationException()
    {
        var machine = new TestStateMachine();
        var (first, second, _) = RegisterEvents(machine);
        var composite = Assert.IsType<CompositeEvent<TestSagaInstance>>(
            machine.ConfigureCompositeEvent(
                _ => null!,
                first,
                second));

        var exception = Assert.Throws<InvalidOperationException>(() =>
            composite.TryComplete(new TestSagaInstance(), first));

        Assert.Contains(typeof(TestSagaInstance).FullName!, exception.Message);
    }

    [Fact]
    public void When_WhenCompositeBelongsToAnotherMachine_ThrowsInvalidOperationException()
    {
        var machine = new TestStateMachine();
        RegisterEvents(machine);
        var foreignMachine = new TestStateMachine();
        var (foreignFirst, foreignSecond, _) = RegisterEvents(foreignMachine);
        var foreignComposite = foreignMachine.ConfigureCompositeEvent(
            saga => saga.CompositeStatus,
            foreignFirst,
            foreignSecond);

        var exception = Assert.Throws<InvalidOperationException>(() =>
            machine.ConfigureWhen(foreignComposite));

        Assert.Contains("not registered", exception.Message);
    }

    [Fact]
    public void Initially_RegistersCompositeBehaviorForInitialState()
    {
        var machine = new TestStateMachine();
        var (first, second, _) = RegisterEvents(machine);
        var composite = machine.ConfigureCompositeEvent(
            saga => saga.CompositeStatus,
            first,
            second);
        var behavior = machine.ConfigureWhen(composite);

        machine.ConfigureInitially(behavior);

        Assert.True(machine.TryGetCompositeBehaviors(
            State.Initial.Name,
            first,
            out var registrations));
        var registration = Assert.Single(registrations);
        Assert.Same(composite, registration.CompositeEvent);
        Assert.Same(behavior, registration.Behavior);
    }

    [Fact]
    public void RegisterBehaviors_WhenStateAndCompositeAreDuplicated_ThrowsInvalidOperationException()
    {
        var machine = new TestStateMachine();
        var (first, second, _) = RegisterEvents(machine);
        var composite = machine.ConfigureCompositeEvent(
            saga => saga.CompositeStatus,
            first,
            second);

        var exception = Assert.Throws<InvalidOperationException>(() =>
            machine.ConfigureInitially(
                machine.ConfigureWhen(composite),
                machine.ConfigureWhen(composite)));

        Assert.Contains(State.Initial.Name, exception.Message);
    }

    [Fact]
    public void SameCompositeBehavior_CanBeRegisteredForDifferentStates()
    {
        var machine = new TestStateMachine();
        var gathering = machine.ConfigureState("Gathering");
        var (first, second, _) = RegisterEvents(machine);
        var composite = machine.ConfigureCompositeEvent(
            saga => saga.CompositeStatus,
            first,
            second);

        machine.ConfigureInitially(machine.ConfigureWhen(composite));
        machine.ConfigureDuring(gathering, machine.ConfigureWhen(composite));

        Assert.True(machine.TryGetCompositeBehaviors(
            State.Initial.Name,
            first,
            out var initialRegistrations));
        Assert.True(machine.TryGetCompositeBehaviors(
            gathering.Name,
            first,
            out var gatheringRegistrations));
        Assert.Single(initialRegistrations);
        Assert.Single(gatheringRegistrations);
    }

    [Fact]
    public void TryGetCompositeBehaviors_WhenEventIsShared_ReturnsAllInDefinitionOrder()
    {
        var machine = new TestStateMachine();
        var (shared, second, third) = RegisterEvents(machine);
        var firstComposite = machine.ConfigureCompositeEvent(
            saga => saga.CompositeStatus,
            shared,
            second);
        var secondComposite = machine.ConfigureCompositeEvent(
            saga => saga.SecondaryCompositeStatus,
            shared,
            third);

        machine.ConfigureInitially(
            machine.ConfigureWhen(firstComposite),
            machine.ConfigureWhen(secondComposite));

        Assert.True(machine.TryGetCompositeBehaviors(
            State.Initial.Name,
            shared,
            out var registrations));
        Assert.Collection(
            registrations,
            item => Assert.Same(firstComposite, item.CompositeEvent),
            item => Assert.Same(secondComposite, item.CompositeEvent));
    }

    [Fact]
    public void TryGetCompositeBehaviors_WhenCompositeIsNotActiveInState_ReturnsFalseAndEmptyList()
    {
        var machine = new TestStateMachine();
        var gathering = machine.ConfigureState("Gathering");
        var (first, second, _) = RegisterEvents(machine);
        var composite = machine.ConfigureCompositeEvent(
            saga => saga.CompositeStatus,
            first,
            second);
        machine.ConfigureDuring(gathering, machine.ConfigureWhen(composite));

        var found = machine.TryGetCompositeBehaviors(
            State.Initial.Name,
            first,
            out var registrations);

        Assert.False(found);
        Assert.Empty(registrations);
    }

    private static (
        SagaEvent<TestEvent> First,
        SagaEvent<SecondTestEvent> Second,
        SagaEvent<ThirdTestEvent> Third) RegisterEvents(TestStateMachine machine)
    {
        var first = machine.ConfigureEvent<TestEvent>(configuration =>
            configuration.CorrelateById(message => message.SagaId));
        var second = machine.ConfigureEvent<SecondTestEvent>(configuration =>
            configuration.CorrelateById(message => message.SagaId));
        var third = machine.ConfigureEvent<ThirdTestEvent>(configuration =>
            configuration.CorrelateById(message => message.SagaId));

        return (first, second, third);
    }
}
