using Asyncomnia.Messaging.DependencyInjection;
using Asyncomnia.Messaging.Outbox;
using Asyncomnia.Messaging.SqlServer.IntegrationTests.Infrastructure;
using Asyncomnia.Messaging.SqlServer.IntegrationTests.TestDoubles;
using Dapper;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Asyncomnia.Messaging.SqlServer.IntegrationTests.Outbox;

[Collection(SqlServerCollection.Name)]
public sealed class SqlServerOutboxIntegrationTests : IAsyncLifetime
{
    private readonly string _connectionString;
    private IHost? _host;

    public SqlServerOutboxIntegrationTests(SqlServerContainerFixture fixture)
    {
        _connectionString = fixture.ConnectionString;
    }

    [Fact]
    public async Task Commit_WritesDomainAndOutboxRecords()
    {
        await using var scope = _host!.Services.CreateAsyncScope();
        var unitOfWork = scope.ServiceProvider.GetRequiredService<IIntegrationUnitOfWork>();
        var publisher = scope.ServiceProvider.GetRequiredService<IEventPublisher>();
        var orderId = Guid.NewGuid();

        await unitOfWork.BeginAsync();
        await unitOfWork.InsertOrderAsync(orderId, "Committed order");
        await publisher.PublishAsync(new OrderCreatedEvent(orderId));
        await unitOfWork.CommitAsync();

        Assert.Equal(1, await CountOrdersAsync());
        Assert.Equal(1, await CountOutboxMessagesAsync());

        var store = scope.ServiceProvider.GetRequiredService<IOutboxStore>();
        var claimedMessages = await store.ClaimAsync(10, TimeSpan.FromMinutes(1));
        var claimedMessage = Assert.Single(claimedMessages);

        Assert.Equal("events/orders/order-created", claimedMessage.Message.ContractType);
        Assert.Contains(orderId.ToString(), claimedMessage.Message.MessageJson);
    }

    [Fact]
    public async Task Rollback_DoesNotWriteDomainOrOutboxRecords()
    {
        await using var scope = _host!.Services.CreateAsyncScope();
        var unitOfWork = scope.ServiceProvider.GetRequiredService<IIntegrationUnitOfWork>();
        var publisher = scope.ServiceProvider.GetRequiredService<IEventPublisher>();
        var orderId = Guid.NewGuid();

        await unitOfWork.BeginAsync();
        await unitOfWork.InsertOrderAsync(orderId, "Rolled back order");
        await publisher.PublishAsync(new OrderCreatedEvent(orderId));
        await unitOfWork.RollbackAsync();

        Assert.Equal(0, await CountOrdersAsync());
        Assert.Equal(0, await CountOutboxMessagesAsync());
    }

    [Fact]
    public async Task PublishAsync_WithoutActiveTransaction_WritesStandaloneOutboxRecord()
    {
        await using var scope = _host!.Services.CreateAsyncScope();
        var unitOfWork = scope.ServiceProvider.GetRequiredService<IIntegrationUnitOfWork>();
        var publisher = scope.ServiceProvider.GetRequiredService<IEventPublisher>();
        var orderId = Guid.NewGuid();

        Assert.Null(unitOfWork.CurrentTransaction);

        await publisher.PublishAsync(new OrderCreatedEvent(orderId));

        Assert.Null(unitOfWork.CurrentTransaction);
        Assert.Equal(0, await CountOrdersAsync());
        Assert.Equal(1, await CountOutboxMessagesAsync());

        var store = scope.ServiceProvider.GetRequiredService<IOutboxStore>();
        var claimedMessages = await store.ClaimAsync(10, TimeSpan.FromMinutes(1));
        var claimedMessage = Assert.Single(claimedMessages);

        Assert.Equal("events/orders/order-created", claimedMessage.Message.ContractType);
        Assert.Contains(orderId.ToString(), claimedMessage.Message.MessageJson);
    }

    [Fact]
    public async Task PublishAsync_WithHeaders_StoresHeadersAndReturnsThemWhenClaimed()
    {
        await using var scope = _host!.Services.CreateAsyncScope();
        var publisher = scope.ServiceProvider.GetRequiredService<IEventPublisher>();
        var headers = new Dictionary<string, string>
        {
            ["tenant-id"] = "acme",
            ["user-name"] = "Zażółć \"gęślą\" jaźń"
        };

        await publisher.PublishAsync(
            new OrderCreatedEvent(Guid.NewGuid()),
            new MessageDispatchOptions { Headers = headers });

        var store = scope.ServiceProvider.GetRequiredService<IOutboxStore>();
        var claimedMessage = Assert.Single(await store.ClaimAsync(10, TimeSpan.FromMinutes(1)));

        Assert.Equal(2, claimedMessage.Message.Headers.Count);
        Assert.Equal("acme", claimedMessage.Message.Headers["tenant-id"]);
        Assert.Equal("Zażółć \"gęślą\" jaźń", claimedMessage.Message.Headers["user-name"]);
    }

    [Fact]
    public async Task PublishAsync_WithoutHeaders_StoresNullAndReturnsEmptyHeadersWhenClaimed()
    {
        await using var scope = _host!.Services.CreateAsyncScope();
        var publisher = scope.ServiceProvider.GetRequiredService<IEventPublisher>();

        await publisher.PublishAsync(new OrderCreatedEvent(Guid.NewGuid()));

        Assert.Equal(
            1,
            await ExecuteScalarAsync<int>("SELECT COUNT(*) FROM [asyncomnia].[Outbox] WHERE [Headers] IS NULL"));

        var store = scope.ServiceProvider.GetRequiredService<IOutboxStore>();
        var claimedMessage = Assert.Single(await store.ClaimAsync(10, TimeSpan.FromMinutes(1)));

        Assert.Empty(claimedMessage.Message.Headers);
    }

    public async Task InitializeAsync()
    {
        var builder = Host.CreateApplicationBuilder();

        builder.Services.AddScoped<IIntegrationUnitOfWork>(_ =>
            new IntegrationUnitOfWork(_connectionString));

        builder.Services
            .AddAsyncomniaMessaging()
            .UseSqlServer(sql =>
            {
                sql.UseConnectionString(_connectionString);
                sql.UseAdoNet<IIntegrationUnitOfWork>();
            })
            .UseOutbox();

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

    private async Task EnsureDomainSchemaAsync()
    {
        const string sql = @"
            IF OBJECT_ID(N'[dbo].[Orders]', N'U') IS NULL
            BEGIN
                CREATE TABLE [dbo].[Orders]
                (
                    [Id] uniqueidentifier NOT NULL,
                    [Description] nvarchar(200) NOT NULL,
                    CONSTRAINT [PK_Orders] PRIMARY KEY CLUSTERED ([Id])
                );
            END";

        await ExecuteNonQueryAsync(sql);
    }

    private async Task CleanDatabaseAsync()
    {
        const string sql = @"
            DELETE FROM [asyncomnia].[Outbox];
            DELETE FROM [dbo].[Orders]";

        await ExecuteNonQueryAsync(sql);
    }

    private Task<int> CountOrdersAsync()
    {
        return ExecuteScalarAsync<int>("SELECT COUNT(*) FROM [dbo].[Orders]");
    }

    private Task<int> CountOutboxMessagesAsync()
    {
        return ExecuteScalarAsync<int>("SELECT COUNT(*) FROM [asyncomnia].[Outbox]");
    }

    private async Task<T?> ExecuteScalarAsync<T>(string sql)
    {
        await using var connection = new SqlConnection(_connectionString);

        return await connection.ExecuteScalarAsync<T>(sql);
    }

    private async Task ExecuteNonQueryAsync(string sql)
    {
        await using var connection = new SqlConnection(_connectionString);

        await connection.ExecuteAsync(sql);
    }
}
