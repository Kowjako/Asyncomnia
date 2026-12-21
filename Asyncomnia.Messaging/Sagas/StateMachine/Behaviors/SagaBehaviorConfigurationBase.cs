namespace Asyncomnia.Messaging.Sagas;

// just a marker for different (message / composite) behavior configurations
public abstract class SagaBehaviorConfiguration<TSagaInstance> where TSagaInstance : AsyncomniaSagaInstance
{ }

// shared implementation for default message behavior and composite message behavior
public abstract class SagaBehaviorConfigurationBase<TSagaInstance, TContext, TSelf> : SagaBehaviorConfiguration<TSagaInstance>
    where TSagaInstance : AsyncomniaSagaInstance
    where TContext : BaseSagaContext<TSagaInstance>
    where TSelf : SagaBehaviorConfigurationBase<TSagaInstance, TContext, TSelf> // TSelf return same type, so different configurations can return themselves in fluent api
{
    private readonly List<Func<TContext, ValueTask>> _activities = [];
    private readonly IReadOnlyList<State> _registeredStates;

    private protected SagaBehaviorConfigurationBase(IReadOnlyList<State> registeredStates)
    {
        ArgumentNullException.ThrowIfNull(registeredStates);
        _registeredStates = registeredStates;
    }

    private protected IReadOnlyList<State> RegisteredStates => _registeredStates;

    // Creates an empty configuration of the same kind for If/IfElse branches
    private protected abstract TSelf CreateActionBuilder();

    public TSelf Then(Action<TContext> action)
    {
        ArgumentNullException.ThrowIfNull(action);

        return AddActivity(ctx =>
        {
            action(ctx);
            return ValueTask.CompletedTask;
        });
    }

    public TSelf ThenAsync(Func<TContext, Task> action)
    {
        ArgumentNullException.ThrowIfNull(action);

        return AddActivity(async ctx => await action(ctx));
    }

    public TSelf If(Func<TContext, bool> predicate, Action<TSelf> action)
    {
        ArgumentNullException.ThrowIfNull(predicate);

        return IfAsync(ctx => Task.FromResult(predicate(ctx)), action);
    }

    public TSelf IfAsync(Func<TContext, Task<bool>> predicate, Action<TSelf> action)
    {
        ArgumentNullException.ThrowIfNull(predicate);
        ArgumentNullException.ThrowIfNull(action);

        var actionBuilder = BuildActionBuilder(action);

        return AddActivity(async ctx =>
        {
            if (await predicate(ctx))
            {
                await actionBuilder.ExecuteActivitiesAsync(ctx);
            }
        });
    }

    public TSelf IfElse(Func<TContext, bool> predicate, Action<TSelf> ifAction, Action<TSelf> elseAction)
    {
        ArgumentNullException.ThrowIfNull(predicate);

        return IfElseAsync(ctx => Task.FromResult(predicate(ctx)), ifAction, elseAction);
    }

    public TSelf IfElseAsync(Func<TContext, Task<bool>> predicate, Action<TSelf> ifAction, Action<TSelf> elseAction)
    {
        ArgumentNullException.ThrowIfNull(predicate);
        ArgumentNullException.ThrowIfNull(ifAction);
        ArgumentNullException.ThrowIfNull(elseAction);

        var ifActionBuilder = BuildActionBuilder(ifAction);
        var elseActionBuilder = BuildActionBuilder(elseAction);

        return AddActivity(async ctx =>
        {
            var actionBuilder = await predicate(ctx) ? ifActionBuilder : elseActionBuilder;
            await actionBuilder.ExecuteActivitiesAsync(ctx);
        });
    }

    public TSelf TransitionTo(State state)
    {
        ArgumentNullException.ThrowIfNull(state);

        if (!_registeredStates.Contains(state))
        {
            throw new InvalidOperationException($"Cannot transition to state '{state.Name}' because it is not registered in the state machine. Register states before configuring transitions.");
        }

        return SetCurrentState(state.Name);
    }

    public TSelf Finalize()
    {
        return SetCurrentState(State.Final.Name);
    }

    private protected async ValueTask ExecuteActivitiesAsync(TContext context)
    {
        foreach (var activity in _activities)
        {
            context.CancellationToken.ThrowIfCancellationRequested();
            await activity(context);
        }
    }

    private TSelf AddActivity(Func<TContext, ValueTask> activity)
    {
        _activities.Add(activity);
        return (TSelf)this;
    }

    private TSelf SetCurrentState(string stateName)
    {
        return AddActivity(ctx =>
        {
            ctx.State.CurrentState = stateName;
            return ValueTask.CompletedTask;
        });
    }

    // Every If/IfElse branch is configured once, here, into its own separate configuration.
    // At runtime the If activity only executes that prepared branch.
    //
    // Calling action(this) inside the activity (if (await predicate(ctx)) action(this);) looks
    // natural, but action is configuration code: it calls this.Then(...), which APPENDS new activities
    // to this behavior's list while the behavior is running:
    //
    //   When(OrderSubmitted)
    //      .Then(A)
    //      .If(
    //          ctx => ctx.State.IsVip,
    //          vip => vip.Then(B))
    //      .Then(D);
    //
    //   expected:                  A, B, D
    //   action(this), 1st message: A, D, B          B lands at the end of the list
    //   action(this), 2nd message: A, D, B, B       the list keeps growing...
    //
    // The state machine (and its behaviors) is a singleton shared by all saga instances, so appended
    // activities stay there forever and run for every following message. With foreach it fails with
    // "Collection was modified", and concurrent messages would modify the same List<T>.
    //
    // Returned as the base type, so ExecuteActivitiesAsync (private protected) can be called on it.
    private SagaBehaviorConfigurationBase<TSagaInstance, TContext, TSelf> BuildActionBuilder(Action<TSelf> action)
    {
        var actionBuilder = CreateActionBuilder();
        action(actionBuilder);
        return actionBuilder;
    }
}