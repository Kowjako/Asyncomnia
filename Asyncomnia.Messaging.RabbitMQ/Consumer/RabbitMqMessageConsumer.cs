using System.Collections.Concurrent;
using Asyncomnia.Messaging.Dispatching;
using Asyncomnia.Messaging.Inbound;
using Asyncomnia.Messaging.Internal.Serialization;
using Asyncomnia.Messaging.RabbitMQ.Consumer.DeadLettering;
using Asyncomnia.Messaging.RabbitMQ.Consumer.Unhandled;
using Asyncomnia.Messaging.RabbitMQ.Infrastructure.Amqp.Serialization;
using Asyncomnia.Messaging.Retry;
using Microsoft.Extensions.DependencyInjection;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Asyncomnia.Messaging.RabbitMQ.Consumer;

internal sealed class RabbitMqMessageConsumer(
    IServiceScopeFactory scopeFactory,
    MessageJsonSerializer messageSerializer,
    IInMemoryRetryExecutor retryExecutor,
    IMessageDispatchCatalog dispatchCatalog,
    RabbitMqConsumeErrorStrategy errorStrategy,
    RabbitMqUnhandledMessageStrategy unhandledStrategy) 
{
    private readonly IServiceScopeFactory _scopeFactory = scopeFactory
        ?? throw new ArgumentNullException(nameof(scopeFactory));

    private readonly MessageJsonSerializer _messageSerializer = messageSerializer
        ?? throw new ArgumentNullException(nameof(messageSerializer));

    private readonly IMessageDispatchCatalog _dispatchCatalog = dispatchCatalog
        ?? throw new ArgumentNullException(nameof(dispatchCatalog));

    private readonly RabbitMqConsumeErrorStrategy _errorStrategy = errorStrategy
        ?? throw new ArgumentNullException(nameof(errorStrategy));

    private readonly RabbitMqUnhandledMessageStrategy _unhandledStrategy = unhandledStrategy
       ?? throw new ArgumentNullException(nameof(unhandledStrategy));

    private readonly IInMemoryRetryExecutor _retryExecutor = retryExecutor
        ?? throw new ArgumentNullException(nameof(retryExecutor));

    // we are using class as key, so use referenceEqualityComparer to distinguish instances.
    private readonly ConcurrentDictionary<IChannel, SemaphoreSlim> _channelLocks = new(ReferenceEqualityComparer.Instance);

    public async Task ConsumeAsync(IChannel channel, RabbitMqSubscription subscription, BasicDeliverEventArgs delivery, CancellationToken token)
    {
        var context = new RabbitMqConsumeContext(
            subscription.QueueName,
            delivery.Exchange,
            delivery.RoutingKey,
            delivery.BasicProperties,
            delivery.Body);

        var response = AckResponse.Ack;

        try
        {
            response = await ProcessAsync(delivery, context, subscription, token);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            response = AckResponse.NackWithRequeue;
        }
        catch (Exception ex)
        {
            response = await _errorStrategy.HandleErrorAsync(context, ex, token);
        }

        // RabbitMQ consumer callbacks may run concurrently when dispatcher concurrency
        // is greater than 1 (see CreateChannelOptions.consumerDispatchConcurrency)
        // The .NET client requires acknowledgements performed on
        // the same channel to be serialized, so ACK/NACK operations share a per-channel gate.

        // For example we have prefetch: 5, so we can have 5 parallel handlers at the same time over one channel
        // and we need to ensure when this handlers will be completed and during sending ack, that this operation
        // is thread safe, because one more time: channel is not thread safe.
        var @lock = _channelLocks.GetOrAdd(channel, _ => new SemaphoreSlim(1, 1));

        // pass none token, so when token will throw OperationCancelledException we ensure to send response to broker
        await @lock.WaitAsync(CancellationToken.None);
        try
        {
            // ACK/NACK after try-catch, so if message will be handled correctly, but BasicAck will fail
            // we will not publish message to DLQ
            await ReturnResponseToBrokerAsync(channel, delivery.DeliveryTag, response, CancellationToken.None);
        }
        finally
        {
            @lock.Release();
        }
    }

    private async Task<AckResponse> ProcessAsync(BasicDeliverEventArgs delivery, RabbitMqConsumeContext consumeContext, RabbitMqSubscription subscription, CancellationToken token)
    {
        var contractType = delivery.BasicProperties.Type;

        if (string.IsNullOrWhiteSpace(contractType))
        {
            return await _unhandledStrategy.HandleAsync(
                consumeContext,
                UnhandledMessageReason.MissingContractType,
                token);
        }

        if (!_dispatchCatalog.TryGet(contractType, out var descriptor) || descriptor is null)
        {
            return await _unhandledStrategy.HandleAsync(
                consumeContext,
                UnhandledMessageReason.UnknownContract,
                token);
        }

        if (!subscription.Bindings.ContainsKey(descriptor.MessageType))
        {
            return await _unhandledStrategy.HandleAsync(
                consumeContext,
                UnhandledMessageReason.NotConfiguredForSubscription,
                token);
        }

        InboundMessageContext context;

        try
        {
            var metadata = RabbitMqMessagePropertiesMapper.MapToAsyncomniaProperties(delivery.BasicProperties);
            var message = _messageSerializer.Deserialize(delivery.Body, descriptor.MessageType);

            context = new InboundMessageContext(subscription.QueueName, contractType, message, metadata);
        }
        catch (Exception exception)
        {
            // Invalid metadata or payload will never become valid, so it bypasses all retries
            return await _unhandledStrategy.HandleAsync(consumeContext, UnhandledMessageReason.InvalidMessage, token, exception);
        }

        // Each in-memory retry attempt runs in its own DI scope, so it gets a fresh DbContext,
        // transaction and inbox entry. A failed attempt is rolled back as a whole, so its database
        // writes or tracked EF changes (including outbox messages) never leak into the next attempt.
        // The delay between attempts happens after the scope is disposed, so no locks are held while waiting.
        await _retryExecutor.ExecuteAsync(context, async attemptToken =>
        {
            await using var scope = _scopeFactory.CreateAsyncScope();

            var pipeline = scope.ServiceProvider.GetRequiredService<IInboundMessagePipeline>();
            await pipeline.HandleAsync(context, attemptToken);

        }, token);

        return AckResponse.Ack;
    }

    private static ValueTask ReturnResponseToBrokerAsync(IChannel channel, ulong deliveryTag, AckResponse response, CancellationToken token)
    {
        return response switch
        {
            AckResponse.Ack => channel.BasicAckAsync(deliveryTag, multiple: false, token),
            AckResponse.NackWithRequeue => channel.BasicNackAsync(deliveryTag, multiple: false, requeue: true, token),
            AckResponse.NackWithoutRequeue => channel.BasicNackAsync(deliveryTag, multiple: false, requeue: false, token),
            _ => throw new ArgumentOutOfRangeException(nameof(response))
        };
    }

    // Called when a consumer channel is replaced, so locks of closed channels do not accumulate
    internal void ReleaseChannel(IChannel channel)
    {
        _channelLocks.TryRemove(channel, out _);
    }
}