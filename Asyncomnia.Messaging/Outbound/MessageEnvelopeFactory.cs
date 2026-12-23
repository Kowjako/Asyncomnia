using System.Collections.ObjectModel;

namespace Asyncomnia.Messaging.Outbound;

internal sealed class MessageEnvelopeFactory(TimeProvider timeProvider)
{
    public MessageEnvelope<TMessage> Create<TMessage>(TMessage message, MessageDispatchOptions? options)
        where TMessage: class, IMessage
    {
        ArgumentNullException.ThrowIfNull(message, nameof(message));

        if (options?.CorrelationId == Guid.Empty)
        {
            throw new ArgumentException("Correlation ID in options cannot be empty", nameof(options));
        }

        if (options?.Headers is not null)
        {
            foreach (var (key, value) in options.Headers)
            {
                if (string.IsNullOrWhiteSpace(key))
                {
                    throw new ArgumentException("Custom header key cannot be null", nameof(options));
                }

                if (key.StartsWith("x-", StringComparison.OrdinalIgnoreCase))
                {
                    throw new ArgumentException($"Header {key} is reserved, custom header names cannot start with 'x-' prefix", nameof(options));
                }

                if (value is null)
                {
                    throw new ArgumentException($"Custom header value for key: {key} cannot be empty", nameof(options));
                }
            }
        }

        var metadata = new MessageMetadata(Guid.CreateVersion7(), timeProvider.GetUtcNow())
        {
            CorrelationId = options?.CorrelationId,

            // copy headers, so changing source collection doesnt modify message envelope headers
            Headers = options?.Headers is not null
                ? new Dictionary<string, string>(options.Headers, StringComparer.Ordinal)
                : ReadOnlyDictionary<string, string>.Empty
        };

        return new MessageEnvelope<TMessage>(message, metadata);
    }
}