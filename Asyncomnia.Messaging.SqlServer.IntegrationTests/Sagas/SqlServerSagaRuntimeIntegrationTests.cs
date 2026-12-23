using System.Text.Json;
using Asyncomnia.Messaging.Contracts;
using Asyncomnia.Messaging.DependencyInjection;
using Asyncomnia.Messaging.Inbound;
using Asyncomnia.Messaging.SqlServer.IntegrationTests.Infrastructure;
using Asyncomnia.Messaging.SqlServer.IntegrationTests.TestDoubles;
using Asyncomnia.Messaging.Sagas.Persistence;
using Asyncomnia.Messaging.Sagas;
using Dapper;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Asyncomnia.Messaging.SqlServer.IntegrationTests.Sagas;

[Collection(SqlServerCollection.Name)]
public sealed class SqlServerSagaRuntimeIntegrationTests : IAsyncLifetime
{
    private const string ConsumerId =
        "events/orders/subscription/saga-integration-tests";

    private static readonly JsonSerializerOptions SerializerOptions =
        new(JsonSerializerDefaults.Web);

    private readonly string _connectionString;
    private readonly SagaConcurrencyProbe _concurrencyProbe = new();
    private IHost? _host;

    public SqlServerSagaRuntimeIntegrationTests(
        SqlServerContainerFixture fixture)
    {
        _connectionString = fixture.ConnectionString;
    }

    [Fact]
    public async Task HandleAsync_WhenSagaIsNew_CommitsInboxSagaDomainAndOutboxTogether()
    {
        var sagaId = Guid.NewGuid();
        var orderId = Guid.NewGuid();

        await DispatchAsync(
            Guid.NewGuid(),
            new StartIntegrationOrderSaga(sagaId, orderId, "customer-1"));

        var saga = Assert.IsType<IntegrationRuntimeSaga>(
            await LoadSagaAsync(sagaId));
        Assert.Equal(IntegrationRuntimeStateMachine.ActiveStateName, saga.CurrentState);
        Assert.Equal("customer-1", saga.Customer);
        Assert.Equal(1, saga.StartedCount);
        Assert.Equal(1, await CountAsync("[asyncomnia].[Inbox]"));
        Assert.Equal(1, await CountAsync("[asyncomnia].[Saga]"));
        Assert.Equal(1, await CountAsync("[dbo].[Orders]"));
        Assert.Equal(1, await CountAsync("[asyncomnia].[Outbox]"));

        var outboxMessage = await LoadSingleOutboxMessageAsync();
        Assert.Equal(sagaId, outboxMessage.CorrelationId);
        Assert.Equal(GetContractType<IntegrationSagaProgressed>(), outboxMessage.ContractType);

        var publishedEvent = Assert.IsType<IntegrationSagaProgressed>(
            JsonSerializer.Deserialize<IntegrationSagaProgressed>(
                outboxMessage.MessageJson,
                SerializerOptions));
        Assert.Equal(sagaId, publishedEvent.SagaId);
        Assert.Equal("started", publishedEvent.Stage);
    }

    [Fact]
    public async Task HandleAsync_WhenSagaExists_LoadsAndFinalizesPersistedSaga()
    {
        var sagaId = Guid.NewGuid();

        await DispatchAsync(
            Guid.NewGuid(),
            new StartIntegrationOrderSaga(
                sagaId,
                Guid.NewGuid(),
                "customer-2"));

        await DispatchAsync(
            Guid.NewGuid(),
            new CompleteIntegrationOrderSaga(sagaId, "approved"));

        var saga = Assert.IsType<IntegrationRuntimeSaga>(
            await LoadSagaAsync(sagaId));
        Assert.Equal(State.Final.Name, saga.CurrentState);
        Assert.Equal("approved", saga.CompletionReason);
        Assert.Equal(1, saga.StartedCount);
        Assert.Equal(2, await CountAsync("[asyncomnia].[Inbox]"));
        Assert.Equal(1, await CountAsync("[asyncomnia].[Saga]"));
        Assert.Equal(2, await CountAsync("[asyncomnia].[Outbox]"));
    }

    [Fact]
    public async Task HandleAsync_WhenMessageDoesNotStartMissingSaga_ThrowsWithoutCreatingSaga()
    {
        var sagaId = Guid.NewGuid();

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            DispatchAsync(
                Guid.NewGuid(),
                new CompleteIntegrationOrderSaga(sagaId, "too-early")));

        Assert.Contains("does not start the saga", exception.Message);
        Assert.Null(await LoadSagaAsync(sagaId));
        Assert.Equal(0, await CountAsync("[asyncomnia].[Saga]"));
        Assert.Equal(0, await CountAsync("[asyncomnia].[Inbox]"));
    }

    [Fact]
    public async Task HandleAsync_WhenMessageArrivesAfterSagaIsFinalized_IgnoresItAndCommitsInbox()
    {
        var sagaId = Guid.NewGuid();

        await DispatchAsync(
            Guid.NewGuid(),
            new StartIntegrationOrderSaga(sagaId, Guid.NewGuid(), "customer-late"));
        await DispatchAsync(
            Guid.NewGuid(),
            new CompleteIntegrationOrderSaga(sagaId, "approved"));

        await DispatchAsync(
            Guid.NewGuid(),
            new IncrementIntegrationSaga(sagaId));

        var saga = Assert.IsType<IntegrationRuntimeSaga>(await LoadSagaAsync(sagaId));
        Assert.Equal(State.Final.Name, saga.CurrentState);
        Assert.Equal(0, saga.ProcessedCommands);
        Assert.Equal(3, await CountAsync("[asyncomnia].[Inbox]"));
        Assert.Equal(2, await CountAsync("[asyncomnia].[Outbox]"));
    }

    [Fact]
    public async Task HandleAsync_WhenInitialDeliveryIsDuplicated_ExecutesSagaOnce()
    {
        var messageId = Guid.NewGuid();
        var sagaId = Guid.NewGuid();
        var message = new StartIntegrationOrderSaga(
            sagaId,
            Guid.NewGuid(),
            "duplicate-customer");

        await DispatchAsync(messageId, message);
        await DispatchAsync(messageId, message);

        var saga = Assert.IsType<IntegrationRuntimeSaga>(
            await LoadSagaAsync(sagaId));
        Assert.Equal(1, saga.StartedCount);
        Assert.Equal(1, await CountAsync("[asyncomnia].[Inbox]"));
        Assert.Equal(1, await CountAsync("[asyncomnia].[Saga]"));
        Assert.Equal(1, await CountAsync("[dbo].[Orders]"));
        Assert.Equal(1, await CountAsync("[asyncomnia].[Outbox]"));
    }

    [Fact]
    public async Task HandleAsync_WhenSagaBehaviorFails_RollsBackAllTransactionalChanges()
    {
        var sagaId = Guid.NewGuid();

        var exception = await Assert.ThrowsAsync<SagaIntegrationException>(() =>
            DispatchAsync(
                Guid.NewGuid(),
                new FailIntegrationOrderSaga(
                    sagaId,
                    Guid.NewGuid())));

        Assert.Equal("Simulated saga behavior failure.", exception.Message);
        Assert.Null(await LoadSagaAsync(sagaId));
        Assert.Equal(0, await CountAsync("[asyncomnia].[Inbox]"));
        Assert.Equal(0, await CountAsync("[asyncomnia].[Saga]"));
        Assert.Equal(0, await CountAsync("[dbo].[Orders]"));
        Assert.Equal(0, await CountAsync("[asyncomnia].[Outbox]"));
    }

    [Fact]
    public async Task HandleAsync_WhenTwoMessagesTargetSameSaga_SerializesUpdatesWithoutLosingData()
    {
        var sagaId = Guid.NewGuid();

        await DispatchAsync(
            Guid.NewGuid(),
            new StartIntegrationOrderSaga(
                sagaId,
                Guid.NewGuid(),
                "concurrent-customer"));

        var firstDispatch = DispatchAsync(
            Guid.NewGuid(),
            new IncrementIntegrationSaga(sagaId));

        await _concurrencyProbe.FirstExecutionEntered
            .WaitAsync(TimeSpan.FromSeconds(5));

        var secondDispatch = DispatchAsync(
            Guid.NewGuid(),
            new IncrementIntegrationSaga(sagaId));

        try
        {
            await AssertTaskIsWaitingAsync(secondDispatch);
            Assert.Equal(1, _concurrencyProbe.ExecutionCount);
        }
        finally
        {
            _concurrencyProbe.ReleaseFirstExecution();
        }

        await Task.WhenAll(firstDispatch, secondDispatch)
            .WaitAsync(TimeSpan.FromSeconds(10));

        var saga = Assert.IsType<IntegrationRuntimeSaga>(
            await LoadSagaAsync(sagaId));
        Assert.Equal(2, saga.ProcessedCommands);
        Assert.Equal(2, _concurrencyProbe.ExecutionCount);
        Assert.Equal(3, await CountAsync("[asyncomnia].[Inbox]"));
        Assert.Equal(1, await CountAsync("[asyncomnia].[Saga]"));
    }

    [Fact]
    public async Task HandleEventsAsync_WhenForkJoinCompletes_PersistsMaskAndExecutesCompositeOnce()
    {
        var sagaId = Guid.NewGuid();

        await DispatchAsync(
            Guid.NewGuid(),
            new StartIntegrationOrderSaga(
                sagaId,
                Guid.NewGuid(),
                "fork-join-customer"));

        await DispatchAsync(
            Guid.NewGuid(),
            new IntegrationStockCalculated(sagaId, 10));

        var afterStock = Assert.IsType<IntegrationRuntimeSaga>(
            await LoadSagaAsync(sagaId));
        Assert.Equal(1u, afterStock.CalculationStatus.Mask);
        Assert.Equal(0, afterStock.CalculationCompletedCount);
        Assert.Equal(IntegrationRuntimeStateMachine.ActiveStateName, afterStock.CurrentState);

        await DispatchAsync(
            Guid.NewGuid(),
            new IntegrationPriceCalculated(sagaId, 20));

        var afterPrice = Assert.IsType<IntegrationRuntimeSaga>(
            await LoadSagaAsync(sagaId));
        Assert.Equal(3u, afterPrice.CalculationStatus.Mask);
        Assert.Equal(0, afterPrice.CalculationCompletedCount);

        await DispatchAsync(
            Guid.NewGuid(),
            new IntegrationDeliveryCalculated(sagaId, 30));

        var completed = Assert.IsType<IntegrationRuntimeSaga>(
            await LoadSagaAsync(sagaId));
        Assert.Equal(7u, completed.CalculationStatus.Mask);
        Assert.Equal(1, completed.CalculationCompletedCount);
        Assert.Equal(10, completed.StockCost);
        Assert.Equal(20, completed.Price);
        Assert.Equal(30, completed.DeliveryCost);
        Assert.Equal(IntegrationRuntimeStateMachine.ReadyStateName, completed.CurrentState);

        await DispatchAsync(
            Guid.NewGuid(),
            new IntegrationDeliveryCalculated(sagaId, 99));

        var afterDuplicate = Assert.IsType<IntegrationRuntimeSaga>(
            await LoadSagaAsync(sagaId));
        Assert.Equal(7u, afterDuplicate.CalculationStatus.Mask);
        Assert.Equal(1, afterDuplicate.CalculationCompletedCount);
        Assert.Equal(30, afterDuplicate.DeliveryCost);
        Assert.Equal(IntegrationRuntimeStateMachine.ReadyStateName, afterDuplicate.CurrentState);
        Assert.Equal(5, await CountAsync("[asyncomnia].[Inbox]"));
        Assert.Equal(1, await CountAsync("[asyncomnia].[Saga]"));
        Assert.Equal(1, await CountAsync("[dbo].[Orders]"));
        Assert.Equal(2, await CountAsync("[asyncomnia].[Outbox]"));
    }

    [Fact]
    public async Task HandleAsync_WhenCompositeBehaviorFails_RollsBackLastBitInboxDomainAndOutbox()
    {
        var sagaId = Guid.NewGuid();
        var failingOrderId = Guid.NewGuid();

        await DispatchAsync(
            Guid.NewGuid(),
            new StartIntegrationOrderSaga(
                sagaId,
                Guid.NewGuid(),
                "failing-join-customer"));
        await DispatchAsync(
            Guid.NewGuid(),
            new IntegrationFailingJoinStarted(sagaId, failingOrderId));

        var beforeFailure = Assert.IsType<IntegrationRuntimeSaga>(
            await LoadSagaAsync(sagaId));
        Assert.Equal(1u, beforeFailure.FailingJoinStatus.Mask);

        var exception = await Assert.ThrowsAsync<SagaIntegrationException>(() =>
            DispatchAsync(
                Guid.NewGuid(),
                new IntegrationFailingJoinFinished(sagaId, failingOrderId)));

        Assert.Equal("Simulated composite behavior failure.", exception.Message);

        var afterFailure = Assert.IsType<IntegrationRuntimeSaga>(
            await LoadSagaAsync(sagaId));
        Assert.Equal(1u, afterFailure.FailingJoinStatus.Mask);
        Assert.Equal(0, afterFailure.FailingJoinExecutions);
        Assert.Equal(IntegrationRuntimeStateMachine.ActiveStateName, afterFailure.CurrentState);
        Assert.Equal(2, await CountAsync("[asyncomnia].[Inbox]"));
        Assert.Equal(1, await CountAsync("[asyncomnia].[Saga]"));
        Assert.Equal(1, await CountAsync("[dbo].[Orders]"));
        Assert.Equal(1, await CountAsync("[asyncomnia].[Outbox]"));
    }

    public async Task InitializeAsync()
    {
        var builder = Host.CreateApplicationBuilder();

        builder.Services.AddSingleton(_concurrencyProbe);
        builder.Services.AddScoped<IIntegrationUnitOfWork>(_ =>
            new IntegrationUnitOfWork(_connectionString));

        builder.Services
            .AddAsyncomniaMessaging()
            .RegisterAsyncomniaSaga<IntegrationRuntimeStateMachine, IntegrationRuntimeSaga>("tests/runtime")
            .UseSqlServer(sql =>
            {
                sql.UseConnectionString(_connectionString);
                sql.UseAdoNet<IIntegrationUnitOfWork>();
            })
            .UseOutbox()
            .UseInbox();

        _host = builder.Build();

        await _host.MigrateAsyncomniaAsync();
        await EnsureDomainSchemaAsync();
        await CleanDatabaseAsync();
    }

    public Task DisposeAsync()
    {
        _host?.Dispose();
        return Task.CompletedTask;
    }

    private async Task DispatchAsync<TMessage>(
        Guid messageId,
        TMessage message)
        where TMessage : class, IMessage
    {
        await using var scope = _host!.Services.CreateAsyncScope();
        var pipeline = scope.ServiceProvider
            .GetRequiredService<IInboundMessagePipeline>();
        var context = CreateInboundContext(messageId, message);

        await pipeline.HandleAsync(context);
    }

    private static InboundMessageContext CreateInboundContext<TMessage>(
        Guid messageId,
        TMessage message)
        where TMessage : class, IMessage
    {
        return new InboundMessageContext(
            ConsumerId,
            GetContractType<TMessage>(),
            message,
            new MessageMetadata(messageId, DateTimeOffset.UtcNow));
    }

    private async Task<IntegrationRuntimeSaga?> LoadSagaAsync(
        Guid correlationId)
    {
        await using var scope = _host!.Services.CreateAsyncScope();
        var unitOfWork = scope.ServiceProvider
            .GetRequiredService<IIntegrationUnitOfWork>();
        var repository = scope.ServiceProvider
            .GetRequiredService<ISagaRepository<IntegrationRuntimeSaga>>();

        await unitOfWork.BeginAsync();
        var saga = await repository.GetForUpdateAsync(correlationId, default);
        await unitOfWork.CommitAsync();

        return saga;
    }

    private async Task<OutboxRow> LoadSingleOutboxMessageAsync()
    {
        const string sql = """
            SELECT [ContractType], [MessageJson], [CorrelationId]
            FROM [asyncomnia].[Outbox]
            """;

        await using var connection = new SqlConnection(_connectionString);
        return await connection.QuerySingleAsync<OutboxRow>(sql);
    }

    private async Task EnsureDomainSchemaAsync()
    {
        const string sql = """
            IF OBJECT_ID(N'[dbo].[Orders]', N'U') IS NULL
            BEGIN
                CREATE TABLE [dbo].[Orders]
                (
                    [Id] uniqueidentifier NOT NULL,
                    [Description] nvarchar(200) NOT NULL,
                    CONSTRAINT [PK_Orders] PRIMARY KEY CLUSTERED ([Id])
                );
            END;
            """;

        await ExecuteNonQueryAsync(sql);
    }

    private async Task CleanDatabaseAsync()
    {
        const string sql = """
            DELETE FROM [asyncomnia].[Inbox];
            DELETE FROM [asyncomnia].[Outbox];
            DELETE FROM [asyncomnia].[Saga];
            DELETE FROM [dbo].[Orders];
            """;

        await ExecuteNonQueryAsync(sql);
    }

    private async Task<int> CountAsync(string tableName)
    {
        await using var connection = new SqlConnection(_connectionString);
        return await connection.ExecuteScalarAsync<int>(
            $"SELECT COUNT(*) FROM {tableName}");
    }

    private async Task ExecuteNonQueryAsync(string sql)
    {
        await using var connection = new SqlConnection(_connectionString);
        await connection.ExecuteAsync(sql);
    }

    private static async Task AssertTaskIsWaitingAsync(Task task)
    {
        var delay = Task.Delay(TimeSpan.FromMilliseconds(200));
        var completed = await Task.WhenAny(task, delay);

        Assert.NotSame(task, completed);
    }

    private static string GetContractType<TMessage>()
    {
        return MessageContractResolver.Resolve(typeof(TMessage)).Id;
    }

    private sealed class OutboxRow
    {
        public string ContractType { get; init; } = null!;
        public string MessageJson { get; init; } = null!;
        public Guid? CorrelationId { get; init; }
    }
}

[MessageContract("integration-sagas", "start-integration-order-saga")]
public sealed record StartIntegrationOrderSaga(
    Guid SagaId,
    Guid OrderId,
    string Customer) : IEvent;

[MessageContract("integration-sagas", "complete-integration-order-saga")]
public sealed record CompleteIntegrationOrderSaga(
    Guid SagaId,
    string Reason) : ICommand;

[MessageContract("integration-sagas", "increment-integration-saga")]
public sealed record IncrementIntegrationSaga(Guid SagaId) : ICommand;

[MessageContract("integration-sagas", "fail-integration-order-saga")]
public sealed record FailIntegrationOrderSaga(
    Guid SagaId,
    Guid OrderId) : IEvent;

[MessageContract("integration-sagas", "integration-stock-calculated")]
public sealed record IntegrationStockCalculated(Guid SagaId, int Cost) : IEvent;

[MessageContract("integration-sagas", "integration-price-calculated")]
public sealed record IntegrationPriceCalculated(Guid SagaId, int Price) : IEvent;

[MessageContract("integration-sagas", "integration-delivery-calculated")]
public sealed record IntegrationDeliveryCalculated(Guid SagaId, int Cost) : IEvent;

[MessageContract("integration-sagas", "integration-failing-join-started")]
public sealed record IntegrationFailingJoinStarted(
    Guid SagaId,
    Guid OrderId) : IEvent;

[MessageContract("integration-sagas", "integration-failing-join-finished")]
public sealed record IntegrationFailingJoinFinished(
    Guid SagaId,
    Guid OrderId) : IEvent;

[MessageContract("integration-sagas", "integration-saga-progressed")]
public sealed record IntegrationSagaProgressed(
    Guid SagaId,
    string Stage) : IEvent;

public sealed class IntegrationRuntimeSaga : AsyncomniaSagaInstance
{
    public string Customer { get; set; } = null!;
    public string? CompletionReason { get; set; }
    public int StartedCount { get; set; }
    public int ProcessedCommands { get; set; }
    public int StockCost { get; set; }
    public int Price { get; set; }
    public int DeliveryCost { get; set; }
    public int CalculationCompletedCount { get; set; }
    public int FailingJoinExecutions { get; set; }
    public Guid FailingJoinOrderId { get; set; }
    public CompositeEventStatus CalculationStatus { get; set; } = new();
    public CompositeEventStatus FailingJoinStatus { get; set; } = new();
}

public sealed class IntegrationRuntimeStateMachine
    : AsyncomniaStateMachine<IntegrationRuntimeSaga>
{
    public const string ActiveStateName = "Active";
    public const string ReadyStateName = "Ready";

    public IntegrationRuntimeStateMachine()
    {
        var active = State(ActiveStateName);
        var ready = State(ReadyStateName);
        var started = Event<StartIntegrationOrderSaga>(configuration =>
            configuration.CorrelateById(message => message.SagaId));
        var completed = Event<CompleteIntegrationOrderSaga>(configuration =>
            configuration.CorrelateById(message => message.SagaId));
        var incremented = Event<IncrementIntegrationSaga>(configuration =>
            configuration.CorrelateById(message => message.SagaId));
        var failed = Event<FailIntegrationOrderSaga>(configuration =>
            configuration.CorrelateById(message => message.SagaId));
        var stockCalculated = Event<IntegrationStockCalculated>(configuration =>
            configuration.CorrelateById(message => message.SagaId));
        var priceCalculated = Event<IntegrationPriceCalculated>(configuration =>
            configuration.CorrelateById(message => message.SagaId));
        var deliveryCalculated = Event<IntegrationDeliveryCalculated>(configuration =>
            configuration.CorrelateById(message => message.SagaId));
        var failingJoinStarted = Event<IntegrationFailingJoinStarted>(configuration =>
            configuration.CorrelateById(message => message.SagaId));
        var failingJoinFinished = Event<IntegrationFailingJoinFinished>(configuration =>
            configuration.CorrelateById(message => message.SagaId));

        var calculationCompleted = CompositeEvent(
            saga => saga.CalculationStatus,
            stockCalculated,
            priceCalculated,
            deliveryCalculated);
        var failingJoinCompleted = CompositeEvent(
            saga => saga.FailingJoinStatus,
            failingJoinStarted,
            failingJoinFinished);

        Initially(
            When(started)
                .Then(context =>
                {
                    context.State.Customer = context.Message.Customer;
                    context.State.StartedCount++;
                })
                .ThenAsync(async context =>
                {
                    var unitOfWork = context.Services
                        .GetRequiredService<IIntegrationUnitOfWork>();

                    await unitOfWork.InsertOrderAsync(
                        context.Message.OrderId,
                        "Created by saga",
                        context.CancellationToken);

                    await context.PublishAsync(
                        new IntegrationSagaProgressed(
                            context.State.CorrelationId,
                            "started"));
                })
                .TransitionTo(active),
            When(failed)
                .ThenAsync(async context =>
                {
                    var unitOfWork = context.Services
                        .GetRequiredService<IIntegrationUnitOfWork>();

                    await unitOfWork.InsertOrderAsync(
                        context.Message.OrderId,
                        "Must be rolled back",
                        context.CancellationToken);

                    await context.PublishAsync(
                        new IntegrationSagaProgressed(
                            context.State.CorrelationId,
                            "must-be-rolled-back"));

                    throw new SagaIntegrationException(
                        "Simulated saga behavior failure.");
                }));

        During(
            active,
            When(completed)
                .Then(context =>
                    context.State.CompletionReason = context.Message.Reason)
                .ThenAsync(context =>
                    context.PublishAsync(
                        new IntegrationSagaProgressed(
                            context.State.CorrelationId,
                            "completed")))
                .Finalize(),
            When(incremented)
                .ThenAsync(async context =>
                {
                    var probe = context.Services
                        .GetRequiredService<SagaConcurrencyProbe>();

                    await probe.WaitAsync(context.CancellationToken);
                    context.State.ProcessedCommands++;
                }),
            When(stockCalculated)
                .Then(context =>
                    context.State.StockCost = context.Message.Cost),
            When(priceCalculated)
                .Then(context =>
                    context.State.Price = context.Message.Price),
            When(deliveryCalculated)
                .Then(context =>
                    context.State.DeliveryCost = context.Message.Cost),
            When(calculationCompleted)
                .Then(context => context.State.CalculationCompletedCount++)
                .ThenAsync(context =>
                    context.PublishAsync(
                        new IntegrationSagaProgressed(
                            context.State.CorrelationId,
                            "fork-join-completed")))
                .TransitionTo(ready),
            When(failingJoinStarted)
                .Then(context =>
                    context.State.FailingJoinOrderId = context.Message.OrderId),
            When(failingJoinFinished)
                .Then(context =>
                    context.State.FailingJoinOrderId = context.Message.OrderId),
            When(failingJoinCompleted)
                .ThenAsync(async context =>
                {
                    context.State.FailingJoinExecutions++;

                    var unitOfWork = context.Services
                        .GetRequiredService<IIntegrationUnitOfWork>();

                    await unitOfWork.InsertOrderAsync(
                        context.State.FailingJoinOrderId,
                        "Must be rolled back with composite",
                        context.CancellationToken);

                    await context.PublishAsync(
                        new IntegrationSagaProgressed(
                            context.State.CorrelationId,
                            "composite-must-be-rolled-back"));

                    throw new SagaIntegrationException(
                        "Simulated composite behavior failure.");
                }));

        During(
            ready,
            When(calculationCompleted));
    }
}

public sealed class SagaConcurrencyProbe
{
    private readonly TaskCompletionSource _firstExecutionEntered =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private readonly TaskCompletionSource _releaseFirstExecution =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private int _executionCount;

    public Task FirstExecutionEntered => _firstExecutionEntered.Task;
    public int ExecutionCount => Volatile.Read(ref _executionCount);

    public async Task WaitAsync(CancellationToken token)
    {
        var executionNumber = Interlocked.Increment(ref _executionCount);

        if (executionNumber != 1)
        {
            return;
        }

        _firstExecutionEntered.TrySetResult();
        await _releaseFirstExecution.Task.WaitAsync(token);
    }

    public void ReleaseFirstExecution()
    {
        _releaseFirstExecution.TrySetResult();
    }
}

public sealed class SagaIntegrationException(string message)
    : Exception(message);
