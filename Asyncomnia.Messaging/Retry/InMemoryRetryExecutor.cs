using Asyncomnia.Messaging.Handlers;
using Asyncomnia.Messaging.Inbound;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace Asyncomnia.Messaging.Retry;

internal interface IInMemoryRetryExecutor
{
    Task ExecuteAsync(InboundMessageContext context, Func<CancellationToken, Task> attempt, CancellationToken token = default);
}

internal sealed class InMemoryRetryExecutor(IOptions<InMemoryRetryOptions> options, TimeProvider timeProvider, ILogger<InMemoryRetryExecutor>? logger = null) : IInMemoryRetryExecutor
{
    private readonly IReadOnlyList<TimeSpan> _delays = options?.Value.Delays
        ?? throw new ArgumentNullException(nameof(options));

    private readonly TimeProvider _timeProvider = timeProvider
        ?? throw new ArgumentNullException(nameof(timeProvider));

    private readonly ILogger<InMemoryRetryExecutor> _logger = logger ?? NullLogger<InMemoryRetryExecutor>.Instance;

    public async Task ExecuteAsync(InboundMessageContext context, Func<CancellationToken, Task> attempt, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(attempt);

        // No loop condition on purpose: the loop ends by returning on success, or by the last exception
        // escaping the catch filter once all retries are used (keeps the original stack trace).
        for (var attemptIndex = 0; ; attemptIndex++)
        {
            token.ThrowIfCancellationRequested();

            try
            {
                await attempt(token);
                return;
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception exception) when (attemptIndex < _delays.Count && exception is not PermanentMessageException)
            {
                var retryNumber = attemptIndex + 1;
                var delay = _delays[attemptIndex];

                _logger.LogWarning(exception,
                    "Processing of message {ContractType} with ID {MessageId} by consumer {ConsumerId} failed. In-memory retry {RetryNumber}/{RetryCount} will run after {RetryDelay}",
                    context.ContractType,
                    context.Metadata.MessageId,
                    context.ConsumerId,
                    retryNumber,
                    _delays.Count,
                    delay);

                if (delay > TimeSpan.Zero)
                {
                    await Task.Delay(delay, _timeProvider, token);
                }
            }
        }
    }
}