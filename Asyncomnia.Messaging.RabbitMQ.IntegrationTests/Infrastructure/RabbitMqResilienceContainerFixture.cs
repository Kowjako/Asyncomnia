using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;
using Testcontainers.RabbitMq;

namespace Asyncomnia.Messaging.RabbitMQ.IntegrationTests.Infrastructure;

// Dedicated broker for resilience tests. These tests stop the broker, drop connections and raise
// memory alarms, so they must not share a broker with other integration tests.
public sealed class RabbitMqResilienceContainerFixture : IAsyncLifetime
{
    // Default relative memory watermark in RabbitMQ 4.x
    private const string DefaultMemoryHighWatermark = "0.6";

    private readonly RabbitMqContainer _container =
        new Testcontainers.RabbitMq.RabbitMqBuilder("rabbitmq:4.1.8-management-alpine").Build();

    public string ConnectionString => _container.GetConnectionString();

    public Task InitializeAsync()
    {
        return _container.StartAsync();
    }

    public async Task DisposeAsync()
    {
        await _container.DisposeAsync();
    }

    // Stops only the RabbitMQ application. The container and its mapped port stay the same,
    // so clients can recover to the same address after StartBrokerAsync.
    public Task StopBrokerAsync()
    {
        return RabbitMqCtlAsync("stop_app");
    }

    public async Task StartBrokerAsync()
    {
        await RabbitMqCtlAsync("start_app");
        await RabbitMqCtlAsync("await_startup");
    }

    // Server-initiated close, the client treats it as a connection failure and starts automatic recovery
    public Task CloseAllConnectionsAsync()
    {
        return RabbitMqCtlAsync("close_all_connections", "asyncomnia resilience test");
    }

    // Watermark 0 makes the memory alarm go off immediately: the broker stops reading
    // from connections that publish, so their publisher confirms do not arrive.
    public Task RaiseMemoryAlarmAsync()
    {
        return RabbitMqCtlAsync("set_vm_memory_high_watermark", "0");
    }

    public Task ClearMemoryAlarmAsync()
    {
        return RabbitMqCtlAsync("set_vm_memory_high_watermark", DefaultMemoryHighWatermark);
    }

    // Restores a running broker without memory alarm, even if a previous test failed in the middle
    public async Task EnsureBrokerHealthyAsync()
    {
        await StartBrokerAsync();
        await ClearMemoryAlarmAsync();
    }

    public async Task<int> CountConnectionsAsync()
    {
        return CountLines(await RabbitMqCtlAsync("list_connections", "--silent", "--no-table-headers", "pid"));
    }

    public async Task<int> CountChannelsAsync()
    {
        return CountLines(await RabbitMqCtlAsync("list_channels", "--silent", "--no-table-headers", "pid"));
    }

    // Short-lived helper connection without automatic recovery, used only to inspect or prepare the broker
    public async Task<IConnection> CreateConnectionAsync(CancellationToken token = default)
    {
        var factory = new ConnectionFactory
        {
            Uri = new Uri(ConnectionString),
            AutomaticRecoveryEnabled = false
        };

        return await factory.CreateConnectionAsync(token);
    }

    public async Task DeclareDurableQueueAsync(string queueName)
    {
        await using var connection = await CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        await channel.QueueDeclareAsync(
            queue: queueName,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null);
    }

    public async Task<QueueDeclareOk> GetQueueStatsAsync(string queueName)
    {
        await using var connection = await CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();

        return await channel.QueueDeclarePassiveAsync(queueName);
    }

    public async Task<uint> GetMessageCountAsync(string queueName)
    {
        return (await GetQueueStatsAsync(queueName)).MessageCount;
    }

    public async Task<bool> QueueExistsAsync(string queueName)
    {
        try
        {
            await GetQueueStatsAsync(queueName);
            return true;
        }
        catch (OperationInterruptedException exception) when (exception.ShutdownReason?.ReplyCode == Constants.NotFound)
        {
            return false;
        }
    }

    public async Task DeleteQueueAsync(string queueName)
    {
        try
        {
            await using var connection = await CreateConnectionAsync();
            await using var channel = await connection.CreateChannelAsync();

            await channel.QueueDeleteAsync(queueName);
        }
        catch (OperationInterruptedException)
        {
            // Queue does not exist anymore
        }
    }

    private async Task<string> RabbitMqCtlAsync(params string[] arguments)
    {
        var result = await _container.ExecAsync(["rabbitmqctl", .. arguments]);

        if (result.ExitCode != 0)
        {
            throw new InvalidOperationException(
                $"rabbitmqctl {string.Join(' ', arguments)} failed with exit code {result.ExitCode}: {result.Stderr}");
        }

        return result.Stdout;
    }

    private static int CountLines(string output)
    {
        return output.Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries).Length;
    }
}

[CollectionDefinition(Name)]
public sealed class RabbitMqResilienceCollection : ICollectionFixture<RabbitMqResilienceContainerFixture>
{
    public const string Name = "RabbitMQ resilience tests";
}
