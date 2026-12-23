using Asyncomnia.Messaging.Sagas.Runtime;
using Asyncomnia.Messaging.Sagas;
using Asyncomnia.Messaging.Tests.Sagas.TestDoubles;
using Microsoft.Extensions.Logging;

namespace Asyncomnia.Messaging.Tests.Sagas.Runtime;

public sealed class SagaRuntimeTests
{
    [Fact]
    public void Constructor_WhenRepositoryIsNull_ThrowsArgumentNullException()
    {
        var exception = Assert.Throws<ArgumentNullException>(() =>
            new SagaRuntime<RuntimeStateMachine, TestSagaInstance>(
                null!,
                new RuntimeStateMachine(),
                new TestServiceProvider()));

        Assert.Equal("sagaRepository", exception.ParamName);
    }

    [Fact]
    public void Constructor_WhenStateMachineIsNull_ThrowsArgumentNullException()
    {
        var exception = Assert.Throws<ArgumentNullException>(() =>
            new SagaRuntime<RuntimeStateMachine, TestSagaInstance>(
                new StubSagaRepository<TestSagaInstance>(),
                null!,
                new TestServiceProvider()));

        Assert.Equal("stateMachine", exception.ParamName);
    }

    [Fact]
    public void Constructor_WhenServiceProviderIsNull_ThrowsArgumentNullException()
    {
        var exception = Assert.Throws<ArgumentNullException>(() =>
            new SagaRuntime<RuntimeStateMachine, TestSagaInstance>(
                new StubSagaRepository<TestSagaInstance>(),
                new RuntimeStateMachine(),
                null!));

        Assert.Equal("serviceProvider", exception.ParamName);
    }

    [Fact]
    public async Task HandleAsync_WhenMessageIsNull_ThrowsArgumentNullException()
    {
        var runtime = CreateRuntime(new StubSagaRepository<TestSagaInstance>());

        var exception = await Assert.ThrowsAsync<ArgumentNullException>(() =>
            runtime.HandleAsync(null!, CreateMetadata()));

        Assert.Equal("message", exception.ParamName);
    }

    [Fact]
    public async Task HandleAsync_WhenMetadataIsNull_ThrowsArgumentNullException()
    {
        var runtime = CreateRuntime(new StubSagaRepository<TestSagaInstance>());

        var exception = await Assert.ThrowsAsync<ArgumentNullException>(() =>
            runtime.HandleAsync(new TestEvent(Guid.NewGuid()), null!));

        Assert.Equal("metadata", exception.ParamName);
    }

    [Fact]
    public async Task HandleAsync_WhenMessageIsNotRegistered_ThrowsBeforeAccessingRepository()
    {
        var repository = new StubSagaRepository<TestSagaInstance>();
        var runtime = CreateRuntime(repository);

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            runtime.HandleAsync(new SecondTestEvent(Guid.NewGuid()), CreateMetadata()));

        Assert.Contains(typeof(RuntimeStateMachine).FullName!, exception.Message);
        Assert.Contains(typeof(SecondTestEvent).FullName!, exception.Message);
        Assert.Empty(repository.GetCalls);
        Assert.Empty(repository.InsertCalls);
        Assert.Empty(repository.UpdateCalls);
    }

    [Fact]
    public async Task HandleAsync_WhenInstanceExists_ExecutesCurrentStateBehaviorAndUpdatesInstance()
    {
        var correlationId = Guid.NewGuid();
        var instance = new TestSagaInstance
        {
            CorrelationId = correlationId,
            CurrentState = RuntimeStateMachine.ActiveStateName
        };
        var repository = new StubSagaRepository<TestSagaInstance>();
        repository.EnqueueGetResult(instance);
        var runtime = CreateRuntime(repository);
        using var cancellationTokenSource = new CancellationTokenSource();

        await runtime.HandleAsync(
            new TestEvent(correlationId, "existing"),
            CreateMetadata(),
            cancellationTokenSource.Token);

        var getCall = Assert.Single(repository.GetCalls);
        Assert.Equal(correlationId, getCall.CorrelationId);
        Assert.Equal(cancellationTokenSource.Token, getCall.CancellationToken);
        Assert.Empty(repository.InsertCalls);
        var updateCall = Assert.Single(repository.UpdateCalls);
        Assert.Same(instance, updateCall.Instance);
        Assert.Equal(cancellationTokenSource.Token, updateCall.CancellationToken);
        Assert.Equal(new[] { "active:existing" }, instance.ExecutedActivities);
        Assert.Equal(RuntimeStateMachine.ActiveStateName, instance.CurrentState);
    }

    [Fact]
    public async Task HandleAsync_WhenInstanceDoesNotExist_InsertsExecutesAndUpdatesNewInstance()
    {
        var correlationId = Guid.NewGuid();
        var repository = new StubSagaRepository<TestSagaInstance>();
        repository.EnqueueGetResult(null);
        var runtime = CreateRuntime(repository);

        await runtime.HandleAsync(
            new TestEvent(correlationId, "new"),
            CreateMetadata());

        var insertCall = Assert.Single(repository.InsertCalls);
        Assert.Equal(correlationId, insertCall.Instance.CorrelationId);
        Assert.Equal(new[] { "initial:new" }, insertCall.Instance.ExecutedActivities);
        Assert.Equal(RuntimeStateMachine.ActiveStateName, insertCall.Instance.CurrentState);

        var updateCall = Assert.Single(repository.UpdateCalls);
        Assert.Same(insertCall.Instance, updateCall.Instance);
    }

    [Fact]
    public async Task HandleAsync_WhenInsertLosesRace_LoadsWinnerAndProcessesIt()
    {
        var correlationId = Guid.NewGuid();
        var winner = new TestSagaInstance
        {
            CorrelationId = correlationId
        };
        var repository = new StubSagaRepository<TestSagaInstance>
        {
            InsertResult = false
        };
        repository.EnqueueGetResult(null);
        repository.EnqueueGetResult(winner);
        var runtime = CreateRuntime(repository);

        await runtime.HandleAsync(
            new TestEvent(correlationId, "winner"),
            CreateMetadata());

        Assert.Equal(2, repository.GetCalls.Count);
        Assert.All(repository.GetCalls, call => Assert.Equal(correlationId, call.CorrelationId));
        Assert.Single(repository.InsertCalls);
        var updateCall = Assert.Single(repository.UpdateCalls);
        Assert.Same(winner, updateCall.Instance);
        Assert.Equal(new[] { "initial:winner" }, winner.ExecutedActivities);
        Assert.Equal(RuntimeStateMachine.ActiveStateName, winner.CurrentState);
    }

    [Fact]
    public async Task HandleAsync_WhenInsertLosesRaceAndWinnerCannotBeLoaded_ThrowsDescriptiveException()
    {
        var correlationId = Guid.NewGuid();
        var repository = new StubSagaRepository<TestSagaInstance>
        {
            InsertResult = false
        };
        repository.EnqueueGetResult(null);
        repository.EnqueueGetResult(null);
        var runtime = CreateRuntime(repository);

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            runtime.HandleAsync(new TestEvent(correlationId), CreateMetadata()));

        Assert.Contains(typeof(TestSagaInstance).FullName!, exception.Message);
        Assert.Contains(correlationId.ToString(), exception.Message);
        Assert.Equal(2, repository.GetCalls.Count);
        Assert.Single(repository.InsertCalls);
        Assert.Empty(repository.UpdateCalls);
    }

    [Fact]
    public async Task HandleAsync_WhenCurrentStateHasNoBehavior_ThrowsWithoutUpdatingInstance()
    {
        var correlationId = Guid.NewGuid();
        var instance = new TestSagaInstance
        {
            CorrelationId = correlationId
        };
        var repository = new StubSagaRepository<TestSagaInstance>();
        repository.EnqueueGetResult(instance);
        var runtime = new SagaRuntime<EventWithoutBehaviorStateMachine, TestSagaInstance>(
            repository,
            new EventWithoutBehaviorStateMachine(),
            new TestServiceProvider());

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            runtime.HandleAsync(new TestEvent(correlationId), CreateMetadata()));

        Assert.Contains(typeof(EventWithoutBehaviorStateMachine).FullName!, exception.Message);
        Assert.Contains(typeof(TestEvent).FullName!, exception.Message);
        Assert.Contains(instance.CurrentState, exception.Message);
        Assert.Contains(correlationId.ToString(), exception.Message);
        Assert.Empty(repository.UpdateCalls);
    }

    [Fact]
    public async Task HandleAsync_WhenBehaviorThrows_DoesNotUpdateInstanceAndPropagatesException()
    {
        var correlationId = Guid.NewGuid();
        var instance = new TestSagaInstance
        {
            CorrelationId = correlationId
        };
        var repository = new StubSagaRepository<TestSagaInstance>();
        repository.EnqueueGetResult(instance);
        var runtime = new SagaRuntime<ThrowingStateMachine, TestSagaInstance>(
            repository,
            new ThrowingStateMachine(),
            new TestServiceProvider());

        var exception = await Assert.ThrowsAsync<TestBehaviorException>(() =>
            runtime.HandleAsync(new TestEvent(correlationId), CreateMetadata()));

        Assert.Equal("behavior failed", exception.Message);
        Assert.Empty(repository.UpdateCalls);
    }

    [Fact]
    public async Task HandleAsync_WithMessageCorrelationStrategy_UsesMetadataCorrelationId()
    {
        var correlationId = Guid.NewGuid();
        var repository = new StubSagaRepository<TestSagaInstance>();
        repository.EnqueueGetResult(null);
        var runtime = new SagaRuntime<MetadataCorrelationStateMachine, TestSagaInstance>(
            repository,
            new MetadataCorrelationStateMachine(),
            new TestServiceProvider());

        await runtime.HandleAsync(
            new ScheduledTimeout(),
            CreateMetadata(correlationId));

        Assert.Equal(correlationId, Assert.Single(repository.GetCalls).CorrelationId);
        Assert.Equal(correlationId, Assert.Single(repository.InsertCalls).Instance.CorrelationId);
        Assert.Single(repository.UpdateCalls);
    }

    [Fact]
    public async Task HandleAsync_WhenLastComponentArrives_ExecutesMessageBeforeComposite()
    {
        var correlationId = Guid.NewGuid();
        var instance = new TestSagaInstance { CorrelationId = correlationId };
        var repository = new StubSagaRepository<TestSagaInstance>();
        var runtime = CreateRuntime<CompositeRuntimeStateMachine>(repository);

        repository.EnqueueGetResult(instance);
        await runtime.HandleAsync(new TestEvent(correlationId), CreateMetadata());

        repository.EnqueueGetResult(instance);
        await runtime.HandleAsync(new SecondTestEvent(correlationId), CreateMetadata());

        Assert.Equal(3u, instance.CompositeStatus.Mask);
        Assert.Equal(
            ["message:first", "message:second", "composite"],
            instance.ExecutedActivities);
        Assert.Equal(2, repository.UpdateCalls.Count);
    }

    [Fact]
    public async Task HandleAsync_WhenComponentHasNoMessageBehavior_StillCompletesComposite()
    {
        var correlationId = Guid.NewGuid();
        var instance = new TestSagaInstance { CorrelationId = correlationId };
        var repository = new StubSagaRepository<TestSagaInstance>();
        var runtime = CreateRuntime<CompositeOnlyStateMachine>(repository);

        repository.EnqueueGetResult(instance);
        await runtime.HandleAsync(new TestEvent(correlationId), CreateMetadata());

        repository.EnqueueGetResult(instance);
        await runtime.HandleAsync(new SecondTestEvent(correlationId), CreateMetadata());

        Assert.Equal(3u, instance.CompositeStatus.Mask);
        Assert.Equal(["composite"], instance.ExecutedActivities);
        Assert.Equal(2, repository.UpdateCalls.Count);
    }

    [Fact]
    public async Task HandleAsync_WhenCompletedComponentIsRepeated_DoesNotExecuteCompositeAgain()
    {
        var correlationId = Guid.NewGuid();
        var instance = new TestSagaInstance { CorrelationId = correlationId };
        var repository = new StubSagaRepository<TestSagaInstance>();
        var runtime = CreateRuntime<CompositeOnlyStateMachine>(repository);

        repository.EnqueueGetResult(instance);
        await runtime.HandleAsync(new TestEvent(correlationId), CreateMetadata());
        repository.EnqueueGetResult(instance);
        await runtime.HandleAsync(new SecondTestEvent(correlationId), CreateMetadata());
        repository.EnqueueGetResult(instance);
        await runtime.HandleAsync(new TestEvent(correlationId), CreateMetadata());

        Assert.Equal(3u, instance.CompositeStatus.Mask);
        Assert.Equal(["composite"], instance.ExecutedActivities);
        Assert.Equal(3, repository.UpdateCalls.Count);
    }

    [Fact]
    public async Task HandleAsync_WhenEventCompletesTwoComposites_UpdatesAllMasksBeforeBehaviors()
    {
        var correlationId = Guid.NewGuid();
        var instance = new TestSagaInstance { CorrelationId = correlationId };
        var repository = new StubSagaRepository<TestSagaInstance>();
        var runtime = CreateRuntime<SharedComponentStateMachine>(repository);

        repository.EnqueueGetResult(instance);
        await runtime.HandleAsync(new SecondTestEvent(correlationId), CreateMetadata());
        repository.EnqueueGetResult(instance);
        await runtime.HandleAsync(new ThirdTestEvent(correlationId), CreateMetadata());
        repository.EnqueueGetResult(instance);
        await runtime.HandleAsync(new TestEvent(correlationId), CreateMetadata());

        Assert.Equal(3u, instance.CompositeStatus.Mask);
        Assert.Equal(3u, instance.SecondaryCompositeStatus.Mask);
        Assert.Equal(
            ["A:3:3", "B:3:3"],
            instance.ExecutedActivities);
    }

    [Fact]
    public async Task HandleAsync_WhenMessageBehaviorChangesState_UsesEntryStateComposite()
    {
        var correlationId = Guid.NewGuid();
        var instance = new TestSagaInstance { CorrelationId = correlationId };
        var repository = new StubSagaRepository<TestSagaInstance>();
        var runtime = CreateRuntime<TransitioningComponentStateMachine>(repository);

        repository.EnqueueGetResult(instance);
        await runtime.HandleAsync(new TestEvent(correlationId), CreateMetadata());
        repository.EnqueueGetResult(instance);
        await runtime.HandleAsync(new SecondTestEvent(correlationId), CreateMetadata());

        Assert.Equal(TransitioningComponentStateMachine.ReadyStateName, instance.CurrentState);
        Assert.Equal(["composite:Ready"], instance.ExecutedActivities);
    }

    [Fact]
    public async Task HandleAsync_WhenSameCompositeSpansStates_CarriesPartialMaskToNextState()
    {
        var correlationId = Guid.NewGuid();
        var instance = new TestSagaInstance { CorrelationId = correlationId };
        var repository = new StubSagaRepository<TestSagaInstance>();
        var runtime = CreateRuntime<CrossStateCompositeStateMachine>(repository);

        repository.EnqueueGetResult(instance);
        await runtime.HandleAsync(new TestEvent(correlationId), CreateMetadata());

        Assert.Equal(CrossStateCompositeStateMachine.GatheringStateName, instance.CurrentState);
        Assert.Equal(1u, instance.CompositeStatus.Mask);
        Assert.Empty(instance.ExecutedActivities);

        repository.EnqueueGetResult(instance);
        await runtime.HandleAsync(new SecondTestEvent(correlationId), CreateMetadata());

        Assert.Equal(3u, instance.CompositeStatus.Mask);
        Assert.Equal(["gathering-composite"], instance.ExecutedActivities);
    }

    [Fact]
    public async Task HandleAsync_WhenComponentBehaviorThrows_DoesNotSetCompositeMaskOrUpdateSaga()
    {
        var correlationId = Guid.NewGuid();
        var instance = new TestSagaInstance { CorrelationId = correlationId };
        var repository = new StubSagaRepository<TestSagaInstance>();
        var runtime = CreateRuntime<ThrowingCompositeComponentStateMachine>(repository);
        repository.EnqueueGetResult(instance);

        await Assert.ThrowsAsync<TestBehaviorException>(() =>
            runtime.HandleAsync(new TestEvent(correlationId), CreateMetadata()));

        Assert.Equal(0u, instance.CompositeStatus.Mask);
        Assert.Empty(instance.ExecutedActivities);
        Assert.Empty(repository.UpdateCalls);
    }

    [Fact]
    public async Task HandleAsync_WhenCompositeIsConfiguredOnlyForAnotherState_ThrowsWithoutUpdating()
    {
        var correlationId = Guid.NewGuid();
        var instance = new TestSagaInstance { CorrelationId = correlationId };
        var repository = new StubSagaRepository<TestSagaInstance>();
        var runtime = CreateRuntime<CompositeInAnotherStateStateMachine>(repository);
        repository.EnqueueGetResult(instance);

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            runtime.HandleAsync(new TestEvent(correlationId), CreateMetadata()));

        Assert.Equal(0u, instance.CompositeStatus.Mask);
        Assert.Empty(repository.UpdateCalls);
    }

    [Fact]
    public async Task HandleAsync_WhenInstanceDoesNotExistAndMessageDoesNotStartSaga_ThrowsWithoutInserting()
    {
        var correlationId = Guid.NewGuid();
        var repository = new StubSagaRepository<TestSagaInstance>();
        repository.EnqueueGetResult(null);
        var runtime = CreateRuntime<FinalizingStateMachine>(repository);

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            runtime.HandleAsync(new SecondTestEvent(correlationId), CreateMetadata()));

        Assert.Contains(correlationId.ToString(), exception.Message);
        Assert.Contains(typeof(SecondTestEvent).FullName!, exception.Message);
        Assert.Contains("does not start the saga", exception.Message);
        Assert.Empty(repository.InsertCalls);
        Assert.Empty(repository.UpdateCalls);
    }

    [Fact]
    public async Task HandleAsync_WhenInstanceDoesNotExistAndCompositeStartsSaga_InsertsInstance()
    {
        var correlationId = Guid.NewGuid();
        var repository = new StubSagaRepository<TestSagaInstance>();
        repository.EnqueueGetResult(null);
        var runtime = CreateRuntime<CompositeOnlyStateMachine>(repository);

        await runtime.HandleAsync(new TestEvent(correlationId), CreateMetadata());

        var insertCall = Assert.Single(repository.InsertCalls);
        Assert.Equal(1u, insertCall.Instance.CompositeStatus.Mask);
        Assert.Same(insertCall.Instance, Assert.Single(repository.UpdateCalls).Instance);
    }

    [Fact]
    public async Task HandleAsync_WhenInstanceIsFinalizedAndMessageHasNoBehavior_IgnoresMessageWithoutUpdating()
    {
        var correlationId = Guid.NewGuid();
        var instance = new TestSagaInstance
        {
            CorrelationId = correlationId,
            CurrentState = State.Final.Name
        };
        var repository = new StubSagaRepository<TestSagaInstance>();
        repository.EnqueueGetResult(instance);
        var logger = new Asyncomnia.Messaging.Tests.TestDoubles.CapturingLogger<SagaRuntime<FinalizingStateMachine, TestSagaInstance>>();
        var runtime = new SagaRuntime<FinalizingStateMachine, TestSagaInstance>(
            repository,
            new FinalizingStateMachine(),
            new TestServiceProvider(),
            logger);

        await runtime.HandleAsync(new SecondTestEvent(correlationId), CreateMetadata());

        Assert.Empty(instance.ExecutedActivities);
        Assert.Equal(State.Final.Name, instance.CurrentState);
        Assert.Empty(repository.InsertCalls);
        Assert.Empty(repository.UpdateCalls);
        var entry = Assert.Single(logger.Entries);
        Assert.Equal(LogLevel.Information, entry.LogLevel);
        Assert.Contains(correlationId.ToString(), entry.Message);
        Assert.Contains(nameof(SecondTestEvent), entry.Message);
    }

    [Fact]
    public async Task HandleAsync_WhenFinalStateDefinesBehavior_ExecutesItInsteadOfIgnoring()
    {
        var correlationId = Guid.NewGuid();
        var instance = new TestSagaInstance
        {
            CorrelationId = correlationId,
            CurrentState = State.Final.Name
        };
        var repository = new StubSagaRepository<TestSagaInstance>();
        repository.EnqueueGetResult(instance);
        var runtime = CreateRuntime<FinalStateBehaviorStateMachine>(repository);

        await runtime.HandleAsync(new SecondTestEvent(correlationId), CreateMetadata());

        Assert.Equal(["final"], instance.ExecutedActivities);
        Assert.Same(instance, Assert.Single(repository.UpdateCalls).Instance);
    }

    [Fact]
    public async Task HandleAsync_WhenInsertLosesRaceAndWinnerIsFinalized_IgnoresMessage()
    {
        var correlationId = Guid.NewGuid();
        var winner = new TestSagaInstance
        {
            CorrelationId = correlationId,
            CurrentState = State.Final.Name
        };
        var repository = new StubSagaRepository<TestSagaInstance>
        {
            InsertResult = false
        };
        repository.EnqueueGetResult(null);
        repository.EnqueueGetResult(winner);
        var runtime = CreateRuntime<FinalizingStateMachine>(repository);

        await runtime.HandleAsync(new TestEvent(correlationId), CreateMetadata());

        Assert.Single(repository.InsertCalls);
        Assert.Empty(winner.ExecutedActivities);
        Assert.Empty(repository.UpdateCalls);
    }

    [Fact]
    public async Task HandleAsync_WhenIntermediateStateHasNoBehavior_StillThrows()
    {
        var correlationId = Guid.NewGuid();
        var instance = new TestSagaInstance
        {
            CorrelationId = correlationId,
            CurrentState = FinalizingStateMachine.ActiveStateName
        };
        var repository = new StubSagaRepository<TestSagaInstance>();
        repository.EnqueueGetResult(instance);
        var runtime = CreateRuntime<FinalizingStateMachine>(repository);

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            runtime.HandleAsync(new ThirdTestEvent(correlationId), CreateMetadata()));

        Assert.Contains(FinalizingStateMachine.ActiveStateName, exception.Message);
        Assert.Empty(repository.UpdateCalls);
    }

    private static SagaRuntime<RuntimeStateMachine, TestSagaInstance> CreateRuntime(
        StubSagaRepository<TestSagaInstance> repository)
    {
        return new SagaRuntime<RuntimeStateMachine, TestSagaInstance>(
            repository,
            new RuntimeStateMachine(),
            new TestServiceProvider());
    }

    private static SagaRuntime<TStateMachine, TestSagaInstance> CreateRuntime<TStateMachine>(
        StubSagaRepository<TestSagaInstance> repository)
        where TStateMachine : AsyncomniaStateMachine<TestSagaInstance>, new()
    {
        return new SagaRuntime<TStateMachine, TestSagaInstance>(
            repository,
            new TStateMachine(),
            new TestServiceProvider());
    }

    private static MessageMetadata CreateMetadata(Guid? correlationId = null)
    {
        return new MessageMetadata(Guid.NewGuid(), DateTimeOffset.UtcNow)
        {
            CorrelationId = correlationId
        };
    }

    private sealed class RuntimeStateMachine : AsyncomniaStateMachine<TestSagaInstance>
    {
        public const string ActiveStateName = "Active";

        public RuntimeStateMachine()
        {
            var active = State(ActiveStateName);
            var testEvent = Event<TestEvent>(configuration =>
                configuration.CorrelateById(message => message.SagaId));

            Initially(
                When(testEvent)
                    .Then(context => context.State.ExecutedActivities.Add($"initial:{context.Message.Value}"))
                    .TransitionTo(active));

            During(
                active,
                When(testEvent)
                    .Then(context => context.State.ExecutedActivities.Add($"active:{context.Message.Value}")));
        }
    }

    private sealed class EventWithoutBehaviorStateMachine : AsyncomniaStateMachine<TestSagaInstance>
    {
        public EventWithoutBehaviorStateMachine()
        {
            Event<TestEvent>(configuration =>
                configuration.CorrelateById(message => message.SagaId));
        }
    }

    // TestEvent starts the saga, SecondTestEvent finalizes it, ThirdTestEvent has no behavior in any state
    private sealed class FinalizingStateMachine : AsyncomniaStateMachine<TestSagaInstance>
    {
        public const string ActiveStateName = "Active";

        public FinalizingStateMachine()
        {
            var active = State(ActiveStateName);
            var started = Event<TestEvent>(configuration =>
                configuration.CorrelateById(message => message.SagaId));
            var completed = Event<SecondTestEvent>(configuration =>
                configuration.CorrelateById(message => message.SagaId));
            Event<ThirdTestEvent>(configuration =>
                configuration.CorrelateById(message => message.SagaId));

            Initially(
                When(started)
                    .Then(context => context.State.ExecutedActivities.Add("started"))
                    .TransitionTo(active));

            During(
                active,
                When(completed)
                    .Then(context => context.State.ExecutedActivities.Add("completed"))
                    .Finalize());
        }
    }

    private sealed class FinalStateBehaviorStateMachine : AsyncomniaStateMachine<TestSagaInstance>
    {
        public FinalStateBehaviorStateMachine()
        {
            var started = Event<TestEvent>(configuration =>
                configuration.CorrelateById(message => message.SagaId));
            var late = Event<SecondTestEvent>(configuration =>
                configuration.CorrelateById(message => message.SagaId));

            Initially(When(started).Finalize());

            During(
                global::Asyncomnia.Messaging.Sagas.State.Final,
                When(late).Then(context => context.State.ExecutedActivities.Add("final")));
        }
    }

    private sealed class ThrowingStateMachine : AsyncomniaStateMachine<TestSagaInstance>
    {
        public ThrowingStateMachine()
        {
            var testEvent = Event<TestEvent>(configuration =>
                configuration.CorrelateById(message => message.SagaId));

            Initially(
                When(testEvent)
                    .Then(_ => throw new TestBehaviorException("behavior failed")));
        }
    }

    private sealed class MetadataCorrelationStateMachine : AsyncomniaStateMachine<TestSagaInstance>
    {
        public MetadataCorrelationStateMachine()
        {
            var timeout = Event<ScheduledTimeout>(configuration =>
                configuration.CorrelateByMessageCorrelationId());

            Initially(When(timeout));
        }
    }

    private sealed class CompositeRuntimeStateMachine : AsyncomniaStateMachine<TestSagaInstance>
    {
        public CompositeRuntimeStateMachine()
        {
            var first = Event<TestEvent>(configuration =>
                configuration.CorrelateById(message => message.SagaId));
            var second = Event<SecondTestEvent>(configuration =>
                configuration.CorrelateById(message => message.SagaId));
            var composite = CompositeEvent(
                saga => saga.CompositeStatus,
                first,
                second);

            Initially(
                When(first).Then(context =>
                    context.State.ExecutedActivities.Add("message:first")),
                When(second).Then(context =>
                    context.State.ExecutedActivities.Add("message:second")),
                When(composite).Then(context =>
                    context.State.ExecutedActivities.Add("composite")));
        }
    }

    private sealed class CompositeOnlyStateMachine : AsyncomniaStateMachine<TestSagaInstance>
    {
        public CompositeOnlyStateMachine()
        {
            var first = Event<TestEvent>(configuration =>
                configuration.CorrelateById(message => message.SagaId));
            var second = Event<SecondTestEvent>(configuration =>
                configuration.CorrelateById(message => message.SagaId));
            var composite = CompositeEvent(
                saga => saga.CompositeStatus,
                first,
                second);

            Initially(
                When(composite).Then(context =>
                    context.State.ExecutedActivities.Add("composite")));
        }
    }

    private sealed class SharedComponentStateMachine : AsyncomniaStateMachine<TestSagaInstance>
    {
        public SharedComponentStateMachine()
        {
            var shared = Event<TestEvent>(configuration =>
                configuration.CorrelateById(message => message.SagaId));
            var second = Event<SecondTestEvent>(configuration =>
                configuration.CorrelateById(message => message.SagaId));
            var third = Event<ThirdTestEvent>(configuration =>
                configuration.CorrelateById(message => message.SagaId));
            var firstComposite = CompositeEvent(
                saga => saga.CompositeStatus,
                shared,
                second);
            var secondComposite = CompositeEvent(
                saga => saga.SecondaryCompositeStatus,
                shared,
                third);

            Initially(
                When(firstComposite).Then(context =>
                    context.State.ExecutedActivities.Add(
                        $"A:{context.State.CompositeStatus.Mask}:{context.State.SecondaryCompositeStatus.Mask}")),
                When(secondComposite).Then(context =>
                    context.State.ExecutedActivities.Add(
                        $"B:{context.State.CompositeStatus.Mask}:{context.State.SecondaryCompositeStatus.Mask}")));
        }
    }

    private sealed class TransitioningComponentStateMachine : AsyncomniaStateMachine<TestSagaInstance>
    {
        public const string ReadyStateName = "Ready";

        public TransitioningComponentStateMachine()
        {
            var ready = State(ReadyStateName);
            var first = Event<TestEvent>(configuration =>
                configuration.CorrelateById(message => message.SagaId));
            var second = Event<SecondTestEvent>(configuration =>
                configuration.CorrelateById(message => message.SagaId));
            var composite = CompositeEvent(
                saga => saga.CompositeStatus,
                first,
                second);

            Initially(
                When(first),
                When(second).TransitionTo(ready),
                When(composite).Then(context =>
                    context.State.ExecutedActivities.Add(
                        $"composite:{context.State.CurrentState}")));
        }
    }

    private sealed class ThrowingCompositeComponentStateMachine : AsyncomniaStateMachine<TestSagaInstance>
    {
        public ThrowingCompositeComponentStateMachine()
        {
            var first = Event<TestEvent>(configuration =>
                configuration.CorrelateById(message => message.SagaId));
            var second = Event<SecondTestEvent>(configuration =>
                configuration.CorrelateById(message => message.SagaId));
            var composite = CompositeEvent(
                saga => saga.CompositeStatus,
                first,
                second);

            Initially(
                When(first).Then(_ =>
                    throw new TestBehaviorException("component failed")),
                When(composite));
        }
    }

    private sealed class CrossStateCompositeStateMachine : AsyncomniaStateMachine<TestSagaInstance>
    {
        public const string GatheringStateName = "Gathering";

        public CrossStateCompositeStateMachine()
        {
            var gathering = State(GatheringStateName);
            var first = Event<TestEvent>(configuration =>
                configuration.CorrelateById(message => message.SagaId));
            var second = Event<SecondTestEvent>(configuration =>
                configuration.CorrelateById(message => message.SagaId));
            var composite = CompositeEvent(
                saga => saga.CompositeStatus,
                first,
                second);

            Initially(
                When(first).TransitionTo(gathering),
                When(composite).Then(context =>
                    context.State.ExecutedActivities.Add("initial-composite")));

            During(
                gathering,
                When(composite).Then(context =>
                    context.State.ExecutedActivities.Add("gathering-composite")));
        }
    }

    private sealed class CompositeInAnotherStateStateMachine : AsyncomniaStateMachine<TestSagaInstance>
    {
        public CompositeInAnotherStateStateMachine()
        {
            var gathering = State("Gathering");
            var first = Event<TestEvent>(configuration =>
                configuration.CorrelateById(message => message.SagaId));
            var second = Event<SecondTestEvent>(configuration =>
                configuration.CorrelateById(message => message.SagaId));
            var composite = CompositeEvent(
                saga => saga.CompositeStatus,
                first,
                second);

            During(gathering, When(composite));
        }
    }

    private sealed class TestBehaviorException(string message) : Exception(message);
}
