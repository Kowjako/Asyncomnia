using Asyncomnia.Messaging.Sagas.StateMachine;
using Asyncomnia.Messaging.Sagas.StateMachine.Behavior;
using Asyncomnia.Messaging.Sagas.StateMachine.Configuration;
using Asyncomnia.Messaging.Sagas.StateMachine.Configuration.Composite;
using Asyncomnia.Messaging.Sagas.StateMachine.Context;
using Asyncomnia.Messaging.Sagas.Tests.TestDoubles;

namespace Asyncomnia.Messaging.Sagas.Tests.StateMachine.Behavior;

public sealed class SagaCompositeBehaviorConfigurationTests
{
    [Fact]
    public void Constructor_WhenCompositeEventIsNull_ThrowsArgumentNullException()
    {
        var exception = Assert.Throws<ArgumentNullException>(() =>
            new SagaCompositeBehaviorConfiguration<TestSagaInstance>(
                null!,
                [State.Initial, State.Final]));

        Assert.Equal("linkedEvent", exception.ParamName);
    }

    [Fact]
    public void Constructor_WhenRegisteredStatesAreNull_ThrowsArgumentNullException()
    {
        var exception = Assert.Throws<ArgumentNullException>(() =>
            new SagaCompositeBehaviorConfiguration<TestSagaInstance>(
                CreateCompositeEvent(),
                null!));

        Assert.Equal("registeredStates", exception.ParamName);
    }

    [Fact]
    public async Task ThenAndThenAsync_ExecuteInRegistrationOrder()
    {
        var behavior = CreateBehavior()
            .Then(context => context.State.ExecutedActivities.Add("first"))
            .ThenAsync(async context =>
            {
                await Task.Yield();
                context.State.ExecutedActivities.Add("second");
            })
            .Then(context => context.State.ExecutedActivities.Add("third"));
        var state = new TestSagaInstance();

        await ExecuteAsync(behavior, state);

        Assert.Equal(["first", "second", "third"], state.ExecutedActivities);
    }

    [Fact]
    public async Task IfAndIfElse_UseCompositeContextState()
    {
        var behavior = CreateBehavior()
            .If(
                context => context.State.Condition,
                branch => branch.Then(context =>
                    context.State.ExecutedActivities.Add("if")))
            .IfElse(
                context => context.State.Condition,
                ifBranch => ifBranch.Then(context =>
                    context.State.ExecutedActivities.Add("if-else:true")),
                elseBranch => elseBranch.Then(context =>
                    context.State.ExecutedActivities.Add("if-else:false")));
        var state = new TestSagaInstance { Condition = true };

        await ExecuteAsync(behavior, state);

        Assert.Equal(["if", "if-else:true"], state.ExecutedActivities);
    }

    [Fact]
    public async Task IfAsyncAndIfElseAsync_ExecuteAsynchronousBranches()
    {
        var behavior = CreateBehavior()
            .IfAsync(
                _ => Task.FromResult(true),
                branch => branch.ThenAsync(async context =>
                {
                    await Task.Yield();
                    context.State.ExecutedActivities.Add("if-async");
                }))
            .IfElseAsync(
                _ => Task.FromResult(false),
                ifBranch => ifBranch.Then(context =>
                    context.State.ExecutedActivities.Add("not-executed")),
                elseBranch => elseBranch.Then(context =>
                    context.State.ExecutedActivities.Add("else-async")));
        var state = new TestSagaInstance();

        await ExecuteAsync(behavior, state);

        Assert.Equal(["if-async", "else-async"], state.ExecutedActivities);
    }

    [Fact]
    public async Task TransitionTo_ChangesSagaState()
    {
        var ready = new State("Ready");
        var behavior = CreateBehavior(ready).TransitionTo(ready);
        var state = new TestSagaInstance();

        await ExecuteAsync(behavior, state);

        Assert.Equal(ready.Name, state.CurrentState);
    }

    [Fact]
    public void TransitionTo_WhenStateIsNotRegistered_ThrowsInvalidOperationException()
    {
        var behavior = CreateBehavior();

        var exception = Assert.Throws<InvalidOperationException>(() =>
            behavior.TransitionTo(new State("Unknown")));

        Assert.Contains("Unknown", exception.Message);
    }

    [Fact]
    public async Task Finalize_ChangesSagaStateToFinal()
    {
        var behavior = CreateBehavior().Finalize();
        var state = new TestSagaInstance();

        await ExecuteAsync(behavior, state);

        Assert.Equal(State.Final.Name, state.CurrentState);
    }

    [Fact]
    public async Task ExecuteAsync_ProvidesStateServicesAndTokenWithoutMessage()
    {
        var behavior = CreateBehavior();
        var state = new TestSagaInstance();
        var serviceProvider = new TestServiceProvider();
        var dependency = new ScopedDependency();
        serviceProvider.Add(dependency);
        using var cancellationTokenSource = new CancellationTokenSource();
        CompositeSagaContext<TestSagaInstance>? capturedContext = null;
        behavior.Then(context => capturedContext = context);

        await behavior.ExecuteAsync(
            state,
            serviceProvider,
            cancellationTokenSource.Token);

        Assert.NotNull(capturedContext);
        Assert.Same(state, capturedContext.State);
        Assert.Same(serviceProvider, capturedContext.Services);
        Assert.Same(dependency, capturedContext.Services.GetService(typeof(ScopedDependency)));
        Assert.Equal(cancellationTokenSource.Token, capturedContext.CancellationToken);
        Assert.Null(typeof(CompositeSagaContext<TestSagaInstance>).GetProperty("Message"));
    }

    [Fact]
    public async Task ExecuteAsync_WhenTokenIsCancelled_DoesNotExecuteActivities()
    {
        var behavior = CreateBehavior()
            .Then(context => context.State.ExecutedActivities.Add("not-executed"));
        var state = new TestSagaInstance();
        using var cancellationTokenSource = new CancellationTokenSource();
        cancellationTokenSource.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            behavior.ExecuteAsync(
                state,
                new TestServiceProvider(),
                cancellationTokenSource.Token).AsTask());

        Assert.Empty(state.ExecutedActivities);
    }

    [Fact]
    public async Task PublishAsync_InheritsSagaCorrelationId()
    {
        var sagaId = Guid.NewGuid();
        var state = new TestSagaInstance { CorrelationId = sagaId };
        var serviceProvider = new TestServiceProvider();
        var published = new SecondTestEvent(sagaId);
        var behavior = CreateBehavior()
            .ThenAsync(context => context.PublishAsync(published));

        await behavior.ExecuteAsync(state, serviceProvider, default);

        Assert.Same(published, serviceProvider.EventPublisher.PublishedEvent);
        Assert.Equal(sagaId, serviceProvider.EventPublisher.Options?.CorrelationId);
    }

    [Fact]
    public void Then_WhenActionIsNull_ThrowsArgumentNullException()
    {
        var behavior = CreateBehavior();

        var exception = Assert.Throws<ArgumentNullException>(() =>
            behavior.Then(null!));

        Assert.Equal("action", exception.ParamName);
    }

    private static SagaCompositeBehaviorConfiguration<TestSagaInstance> CreateBehavior(
        params State[] additionalStates)
    {
        State[] registeredStates = [State.Initial, State.Final, .. additionalStates];
        return new SagaCompositeBehaviorConfiguration<TestSagaInstance>(
            CreateCompositeEvent(),
            registeredStates);
    }

    private static CompositeEvent<TestSagaInstance> CreateCompositeEvent()
    {
        var first = new SagaEvent<TestEvent>((message, _) => message.SagaId);
        var second = new SagaEvent<SecondTestEvent>((message, _) => message.SagaId);

        return new CompositeEvent<TestSagaInstance>(
            saga => saga.CompositeStatus,
            first,
            second);
    }

    private static Task ExecuteAsync(
        SagaCompositeBehaviorConfiguration<TestSagaInstance> behavior,
        TestSagaInstance state)
    {
        return behavior.ExecuteAsync(
            state,
            new TestServiceProvider(),
            default).AsTask();
    }
}
