using System.Threading.Channels;
using Asyncomnia.Messaging.RabbitMQ.Infrastructure.Amqp.Channels;
using Asyncomnia.Messaging.RabbitMQ.Infrastructure.Amqp.Connection;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;

namespace Asyncomnia.Messaging.RabbitMQ.Consumer;

// Supervises the consumer of a single subscription queue: owns its channel and keeps it consuming.
//
// RabbitMQ.Client recovers the connection and its channels, but not:
// - a channel closed by the broker (channel-level error) while the connection stays open,
// - a consumer cancelled by the broker (basic.cancel), e.g. when the queue was deleted,
// - consumers after connection recovery (topology recovery is disabled, see RabbitMqConnectionProvider).
//
// Events only wake up the supervision loop, all decisions are made in EnsureConsumingAsync,
// so there is one place that changes the channel and no race with the client's own recovery.
internal sealed class RabbitMqSubscriptionConsumer : IAsyncDisposable
{
    private readonly RabbitMqSubscription _subscription;
    private readonly IRabbitMqChannelFactory _channelFactory;
    private readonly IRabbitMqConnectionProvider _connectionProvider;
    private readonly RabbitMqMessageConsumer _messageConsumer;
    private readonly ILogger<RabbitMqSubscriptionConsumer> _logger;

    private IConnection? _connection;
    private IChannel? _channel;
    private AsyncEventingBasicConsumer? _consumer;
    private bool _queueDeleted;
    private Task? _supervision;

    // Capacity 1 + DropWrite: many events in a row cause a single wake-up
    private readonly Channel<bool> _wakeUps = Channel.CreateBounded<bool>(
        new BoundedChannelOptions(1) { FullMode = BoundedChannelFullMode.DropWrite });

    private readonly CancellationTokenSource _stopping = new();

    private static readonly TimeSpan MaxRetryDelay = TimeSpan.FromSeconds(30);

    // Safety net in case an event is missed
    private static readonly TimeSpan HealthCheckInterval = TimeSpan.FromSeconds(30);

    // Lets RabbitMQ.Client finish its own recovery before we look at the channel
    private static readonly TimeSpan SettleDelay = TimeSpan.FromSeconds(1);

    public RabbitMqSubscriptionConsumer(
       RabbitMqSubscription subscription,
       IRabbitMqChannelFactory channelFactory,
       IRabbitMqConnectionProvider connectionProvider,
       RabbitMqMessageConsumer messageConsumer,
       ILogger<RabbitMqSubscriptionConsumer> logger)
    {
        _subscription = subscription ?? throw new ArgumentNullException(nameof(subscription));
        _channelFactory = channelFactory ?? throw new ArgumentNullException(nameof(channelFactory));
        _connectionProvider = connectionProvider ?? throw new ArgumentNullException(nameof(connectionProvider));
        _messageConsumer = messageConsumer ?? throw new ArgumentNullException(nameof(messageConsumer));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    public async ValueTask StartAsync(CancellationToken token)
    {
        _connection = await _connectionProvider.GetConnectionAsync(token);

        // ConnectionFactory.AutomaticRecoveryEnabled = true, will recovery Connection (TCP) for example
        // if broker will be restarted or something else
        _connection.RecoverySucceededAsync += OnConnectionRecoveredAsync;
        await OpenChannelAsync(token);

        await StartConsumingAsync(token);

        // run background supervisor
        _supervision = SuperviseAsync(_stopping.Token);
    }

    // Single channel per single consumer (queue),
    // running multiple consumers over single channel its antipattern.
    // RabbitMQ Channel is not thread-safe, so if multiple consumers (AsyncEventingBasicConsumer for example)
    // will try at the same time send Ack/Nack it can end up with I/O Exception or TCP buffet exceptions
    // Also during consuming message if we want to publish we need to do this over new channel
    // (or rented from publisher channel pool). It means we cannot consume and publish via the same channel
    // if we want safe code and avoid IO/TCP Exceptions.
    // Gold statement: 1 consumer / 1 listening loop = 1 separate Channel
    private async Task OpenChannelAsync(CancellationToken token)
    {
        var channel = await _channelFactory.CreateAsync(
            new CreateChannelOptions(
                publisherConfirmationsEnabled: false,
                publisherConfirmationTrackingEnabled: false,
                outstandingPublisherConfirmationsRateLimiter: null,
                consumerDispatchConcurrency: _subscription.Settings.DispatcherConcurrency), token);

        channel.ChannelShutdownAsync += OnChannelShutdownAsync;
        _channel = channel;
    }

    private async Task StartConsumingAsync(CancellationToken token)
    {
        var channel = _channel ?? throw new InvalidOperationException("Consumer channel is not open");

        await channel.BasicQosAsync(
            prefetchSize: 0, // 0 means ignore prefetch total size
            prefetchCount: _subscription.Settings.PrefetchCount,
            global: false, // false - means this limit only for this consumer
            cancellationToken: token);

        var consumer = new AsyncEventingBasicConsumer(channel);

        consumer.ReceivedAsync += (_, delivery) =>
            _messageConsumer.ConsumeAsync(channel, _subscription, delivery, delivery.CancellationToken);

        consumer.UnregisteredAsync += OnConsumerUnregisteredAsync;

        try
        {
            await channel.BasicConsumeAsync(
                queue: _subscription.QueueName,
                autoAck: false,
                consumer,
                cancellationToken: token);
        }
        catch (OperationInterruptedException ex) when (ex.ShutdownReason?.ReplyCode == Constants.NotFound)
        {
            // Deleting a queue is an administrative decision, so a deleted queue is never re-declared
            _queueDeleted = true;

            _logger.LogError(
                "RabbitMQ queue {QueueName} does not exist. Its consumer is stopped and the queue will not be re-created",
                _subscription.QueueName);

            // NOT_FOUND is a channel-level error, so the broker has already closed this channel.
            // Release it now instead of keeping a dead channel until the application stops.
            await CloseChannelAsync();

            return;
        }

        _consumer = consumer;
    }

    private async Task SuperviseAsync(CancellationToken token)
    {
        var retryDelay = TimeSpan.Zero;

        // if queue is deleted , stop supervisor
        while (!token.IsCancellationRequested && !_queueDeleted)
        {
            try
            {
                await WaitForWakeUpAsync(retryDelay > TimeSpan.Zero ? retryDelay : HealthCheckInterval, token);
                await Task.Delay(SettleDelay, token);
                await EnsureConsumingAsync(token);

                retryDelay = TimeSpan.Zero;
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                retryDelay = retryDelay == TimeSpan.Zero
                    ? TimeSpan.FromSeconds(1)
                    : TimeSpan.FromTicks(Math.Min(retryDelay.Ticks * 2, MaxRetryDelay.Ticks));

                _logger.LogWarning(ex,
                    "Could not restore RabbitMQ consumer for queue {QueueName}. Next attempt in {RetryDelay}",
                    _subscription.QueueName,
                    retryDelay);
            }
        }
    }

    private async Task EnsureConsumingAsync(CancellationToken token)
    {
        var connection = await _connectionProvider.GetConnectionAsync(token);

        if (!connection.IsOpen)
        {
            // Connection failure: RabbitMQ.Client recovers the connection and channels,
            // RecoverySucceededAsync wakes us up afterwards
            return;
        }

        if (_channel is { IsOpen: true } && _consumer is { IsRunning: true })
        {
            return;
        }

        if (_channel is not { IsOpen: true })
        {
            // Channel closed by the broker while the connection is open, the client does not recover it
            await CloseChannelAsync();
            await OpenChannelAsync(token);
        }

        await StartConsumingAsync(token);

        if (!_queueDeleted)
        {
            _logger.LogInformation("RabbitMQ consumer for queue {QueueName} was restored", _subscription.QueueName);
        }
    }

    private Task OnConnectionRecoveredAsync(object sender, AsyncEventArgs args)
    {
        WakeUp();
        return Task.CompletedTask;
    }

    private async Task CloseChannelAsync()
    {
        if (_channel is null)
        {
            return;
        }

        _channel.ChannelShutdownAsync -= OnChannelShutdownAsync;
        _messageConsumer.ReleaseChannel(_channel);

        await _channel.DisposeAsync();

        _channel = null;
        _consumer = null;
    }

    private Task OnChannelShutdownAsync(object sender, ShutdownEventArgs args)
    {
        if (!_stopping.IsCancellationRequested)
        {
            _logger.LogWarning(
                "RabbitMQ channel of consumer for queue {QueueName} was closed. Initiator={Initiator}, ReplyCode={ReplyCode}, ReplyText={ReplyText}",
                _subscription.QueueName,
                args.Initiator,
                args.ReplyCode,
                args.ReplyText);

            WakeUp();
        }

        return Task.CompletedTask;
    }

    private Task OnConsumerUnregisteredAsync(object sender, ConsumerEventArgs args)
    {
        // Unregistered is also raised when the channel shuts down (ShutdownReason is set then),
        // that case is already handled by OnChannelShutdownAsync
        if (sender is AsyncEventingBasicConsumer { ShutdownReason: not null })
        {
            return Task.CompletedTask;
        }

        if (!_stopping.IsCancellationRequested)
        {
            _logger.LogWarning(
                "RabbitMQ consumer for queue {QueueName} was cancelled by the broker (e.g. the queue was deleted)",
                _subscription.QueueName);

            WakeUp();
        }

        return Task.CompletedTask;
    }

    private async Task WaitForWakeUpAsync(TimeSpan timeout, CancellationToken token)
    {
        using var timeoutSource = CancellationTokenSource.CreateLinkedTokenSource(token);
        timeoutSource.CancelAfter(timeout);

        try
        {
            await _wakeUps.Reader.ReadAsync(timeoutSource.Token);
        }
        catch (OperationCanceledException) when (!token.IsCancellationRequested)
        {
            // Timeout: periodic health check
        }
    }

    private void WakeUp()
    {
        _wakeUps.Writer.TryWrite(true);
    }

    public async ValueTask DisposeAsync()
    {
        if (_stopping.IsCancellationRequested)
        {
            return;
        }

        await _stopping.CancelAsync();

        if (_supervision is not null)
        {
            await _supervision;
        }

        if (_connection is not null)
        {
            _connection.RecoverySucceededAsync -= OnConnectionRecoveredAsync;
        }

        await CloseChannelAsync();
        _stopping.Dispose();
    }
}
