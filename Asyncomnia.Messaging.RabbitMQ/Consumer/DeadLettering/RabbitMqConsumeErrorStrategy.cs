using Asyncomnia.Messaging.Handlers;
using Asyncomnia.Messaging.RabbitMQ.Consumer.Retry;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Asyncomnia.Messaging.RabbitMQ.Consumer.DeadLettering;

internal sealed class RabbitMqConsumeErrorStrategy(
    IRabbitMqDeadLetterPublisher deadLetterPublisher,
    IRabbitMqDelayedRetryPublisher delayedRetryPublisher,
    IOptions<RabbitMqConsumerOptions> options,
    ILogger<RabbitMqConsumeErrorStrategy> logger)
{
    private readonly IRabbitMqDeadLetterPublisher _deadLetterPublisher = deadLetterPublisher
        ?? throw new ArgumentNullException(nameof(deadLetterPublisher));

    private readonly IRabbitMqDelayedRetryPublisher _delayedRetryPublisher = delayedRetryPublisher
        ?? throw new ArgumentNullException(nameof(delayedRetryPublisher));

    private readonly RabbitMqConsumerOptions _options = options?.Value
        ?? throw new ArgumentNullException(nameof(options));

    private readonly ILogger<RabbitMqConsumeErrorStrategy> _logger = logger
        ?? throw new ArgumentNullException(nameof(logger));

    public async ValueTask<AckResponse> HandleErrorAsync(RabbitMqConsumeContext context, Exception exception, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(exception);

        _logger.LogError(
            exception,
            "RabbitMQ message processing failed. Queue={QueueName}, Exchange={ExchangeName}, RoutingKey={RoutingKey}",
            context.QueueName,
            context.ExchangeName,
            context.RoutingKey);

        try
        {
            if (exception is not PermanentMessageException && await _delayedRetryPublisher.TryPublishAsync(context, token))
            {
                _logger.LogWarning("Message from queue {QueueName} was scheduled for broker retry", context.QueueName);
                return AckResponse.Ack;
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            _logger.LogDebug("Retry or dead-letter publishing was cancelled for queue {QueueName}. Message will be requeued", context.QueueName);

            return AckResponse.NackWithRequeue;
        }
        catch (Exception publishException)
        {
            _logger.LogError(
                publishException,
                "Failed to publish message from queue {QueueName} to retry or dead-letter topology. Message will be requeued",
                context.QueueName);

            return AckResponse.NackWithRequeue;
        }

        return await DeadLetterAsync(context, DeadLetterReason.ProcessingFailed, exception, token);
    }

    // Used directly by the consumer for messages that can never be handled, so they bypass all retries
    public async ValueTask<AckResponse> DeadLetterAsync(RabbitMqConsumeContext context, string reason, Exception? exception, CancellationToken token = default)
    {
        if (!_options.DeadLetteringEnabled)
        {
            _logger.LogWarning(exception,
                "Message from queue {QueueName} was rejected because dead-lettering is disabled. ContractType={ContractType}, Reason={Reason}",
                context.QueueName, context.Properties.Type, reason);

            return AckResponse.NackWithoutRequeue;
        }

        try
        {
            await _deadLetterPublisher.PublishAsync(context, reason, exception, token);

            _logger.LogWarning(null,
                "Message from queue {QueueName} was published to the dead-letter exchange. ContractType={ContractType}, Reason={Reason}",
                context.QueueName, context.Properties.Type, reason);

            return AckResponse.Ack;
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            return AckResponse.NackWithRequeue;
        }
        catch (Exception publishException)
        {
            _logger.LogError(publishException,
                "Failed to publish message from queue {QueueName} to dead-letter topology. Message will be requeued",
                context.QueueName);

            return AckResponse.NackWithRequeue;
        }
    }
}
