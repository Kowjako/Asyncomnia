using System.Text;
using Asyncomnia.Messaging.Transport;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Asyncomnia.Messaging.Outbox.Processing;

internal sealed class OutboxBatchProcessor
{
    private readonly IOutboxStore _outboxStore;
    private readonly IOutboundTransport _transport;
    private readonly OutboxOptions _options;
    private readonly ILogger<OutboxBatchProcessor> _logger;

    public OutboxBatchProcessor(
        IOutboxStore outboxStore,
        IOutboundTransport transport,
        IOptions<OutboxOptions> options,
        ILogger<OutboxBatchProcessor> logger)
    {
        _outboxStore = outboxStore;
        _transport = transport;
        _options = options.Value;
        _logger = logger;
    }

    public async Task<int> ProcessBatchAsync(CancellationToken token = default)
    {
        var messages = await _outboxStore.ClaimAsync(_options.BatchSize, _options.LeaseDuration, token);
        foreach (var message in messages)
        {
            await ProcessMessageAsync(message, token);
        }

        return messages.Count;
    }

    private async Task ProcessMessageAsync(ClaimedOutboxMessage claimedMessage, CancellationToken token = default)
    {
        if (claimedMessage.AttemptNumber > _options.MaxAttempts)
        {
            var error = $"Maximum number of attempts exceeded. Attempt: {claimedMessage.AttemptNumber}, maximum: {_options.MaxAttempts}.";

            _logger.LogError(
                "Outbox message {MessageId} was claimed with attempt {AttemptNumber} above the configured maximum {MaxAttempts}",
                claimedMessage.Message.MessageId,
                claimedMessage.AttemptNumber,
                _options.MaxAttempts);

            await FailAsync(claimedMessage, error, token);
            return;
        }

        try
        {
            var metadata = new MessageMetadata(claimedMessage.Message.MessageId, claimedMessage.Message.CreatedAt)
            {
                CorrelationId = claimedMessage.Message.CorrelationId,
                Headers = claimedMessage.Message.Headers,
            };

            var outboundMessage = new OutboundMessage(
                claimedMessage.Message.ContractType,
                Encoding.UTF8.GetBytes(claimedMessage.Message.MessageJson),
                metadata);

            await _transport.DispatchAsync(outboundMessage, token);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            await HandleDispatchFailureAsync(claimedMessage, ex, token);
            return;
        }

        await CompleteAsync(claimedMessage, token);
    }

    private async Task CompleteAsync(ClaimedOutboxMessage claimedMessage, CancellationToken token)
    {
        try
        {
            var completed = await _outboxStore.CompleteAsync(claimedMessage.Message.MessageId, claimedMessage.LeaseId, token);

            if (!completed)
            {
                LogLeaseLost("complete", claimedMessage);
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            // The message is already dispatched, so this is not a dispatch failure: no retry scheduling and no failing.
            // The lease is left to expire and the message will be dispatched again; consumers deduplicate by MessageId.
            _logger.LogWarning(ex,
                "Outbox message {MessageId} was dispatched but could not be marked as processed. It will be dispatched again after lease {LeaseId} expires",
                claimedMessage.Message.MessageId,
                claimedMessage.LeaseId);
        }
    }

    private async Task HandleDispatchFailureAsync(ClaimedOutboxMessage claimedMessage, Exception exception, CancellationToken token)
    {
        if (claimedMessage.AttemptNumber >= _options.MaxAttempts)
        {
            _logger.LogError(exception, "Outbox message {MessageId} failed on its final attempt {AttemptNumber}", claimedMessage.Message.MessageId, claimedMessage.AttemptNumber);
            await FailAsync(claimedMessage, exception.Message, token);
            return;
        }

        _logger.LogWarning(exception, "Outbox message {MessageId} failed on attempt {AttemptNumber}; scheduling retry after {RetryDelay}", claimedMessage.Message.MessageId, claimedMessage.AttemptNumber, _options.RetryDelay);

        var retryScheduled = await _outboxStore.ScheduleRetryAsync(
            claimedMessage.Message.MessageId, claimedMessage.LeaseId, exception.Message, _options.RetryDelay, token);

        if (!retryScheduled)
        {
            LogLeaseLost("schedule retry for", claimedMessage);
        }
    }

    private async Task FailAsync(ClaimedOutboxMessage claimedMessage, string error, CancellationToken token)
    {
        var failed = await _outboxStore.FailAsync(claimedMessage.Message.MessageId, claimedMessage.LeaseId, error, token);

        if (!failed)
        {
            LogLeaseLost("mark as failed", claimedMessage);
        }
    }

    private void LogLeaseLost(string operation, ClaimedOutboxMessage claimedMessage)
    {
        _logger.LogWarning(
            "Could not {Operation} outbox message {MessageId} because lease {LeaseId} is no longer owned",
            operation,
            claimedMessage.Message.MessageId,
            claimedMessage.LeaseId);
    }
}
