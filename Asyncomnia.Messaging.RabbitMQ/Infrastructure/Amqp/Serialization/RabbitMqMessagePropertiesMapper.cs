using System.Collections.ObjectModel;
using System.Text;
using RabbitMQ.Client;

namespace Asyncomnia.Messaging.RabbitMQ.Infrastructure.Amqp.Serialization;

internal static class RabbitMqMessagePropertiesMapper
{
    public const string JsonContentType = "application/json";
    public const string Utf8ContentEncoding = "utf-8";

    public static BasicProperties MapToBrokerProperties(string contractType, MessageMetadata metadata)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(contractType);
        ArgumentNullException.ThrowIfNull(metadata);

        return new BasicProperties
        {
            ContentType = JsonContentType,
            ContentEncoding = Utf8ContentEncoding,
            Type = contractType,
            MessageId = metadata.MessageId.ToString("D"),
            CorrelationId = metadata.CorrelationId?.ToString("D"),
            Timestamp = new AmqpTimestamp(metadata.CreatedAt.ToUnixTimeSeconds()),
            Headers = MapToBrokerHeaders(metadata.Headers),
            DeliveryMode = DeliveryModes.Persistent
        };
    }

    public static MessageMetadata MapToAsyncomniaProperties(IReadOnlyBasicProperties brokerProperties)
    {
        ArgumentNullException.ThrowIfNull(brokerProperties);

        if (!Guid.TryParse(brokerProperties.MessageId, out var messageId) || messageId == Guid.Empty)
        {
            throw new InvalidOperationException($"RabbitMQ message has invalid MessageId: {brokerProperties.MessageId}");
        }

        DateTimeOffset createdAt;

        try
        {
            createdAt = DateTimeOffset.FromUnixTimeSeconds(brokerProperties.Timestamp.UnixTime);
        }
        catch (ArgumentOutOfRangeException exception)
        {
            throw new InvalidOperationException($"RabbitMQ message has invalid Timestamp: {brokerProperties.Timestamp.UnixTime}", exception);
        }

        Guid? correlationId = null;

        if (!string.IsNullOrEmpty(brokerProperties.CorrelationId))
        {
            if (!Guid.TryParse(brokerProperties.CorrelationId, out var parsed) || parsed == Guid.Empty)
            {
                throw new InvalidOperationException($"RabbitMQ message has invalid CorrelationId: {brokerProperties.CorrelationId}");
            }

            correlationId = parsed;
        }

        return new MessageMetadata(messageId, createdAt) 
        { 
            CorrelationId = correlationId,
            Headers = MapToAsyncomniaHeaders(brokerProperties.Headers)
        };
    }

    private static IDictionary<string, object?>? MapToBrokerHeaders(IReadOnlyDictionary<string, string> headers)
    {
        if (headers is null || headers.Count == 0)
        {
            return null;
        }

        var messageHeaders = new Dictionary<string, object?>(headers.Count);

        foreach (var header in headers)
        {
            messageHeaders[header.Key] = header.Value;
        }

        return messageHeaders;
    }

    private static IReadOnlyDictionary<string, string> MapToAsyncomniaHeaders(IDictionary<string, object?>? brokerHeaders)
    {
        if (brokerHeaders is null || brokerHeaders.Count == 0)
        {
            return ReadOnlyDictionary<string, string>.Empty;
        }

        Dictionary<string, string>? headers = null;

        foreach (var (name, value) in brokerHeaders)
        {
            // x- headers belong to the broker or to Asyncomnia infrastructure (retry, dead-lettering)
            if (name.StartsWith("x-", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            var text = value switch
            {
                byte[] bytes => Encoding.UTF8.GetString(bytes), // long string as returned by RabbitMQ.Client
                string str => str,                              // e.g. properties built in-process
                _ => null                                       // numbers, tables, arrays: not produced by our API
            };

            if (text is null)
            {
                continue;
            }

            headers ??= new Dictionary<string, string>(StringComparer.Ordinal);
            headers[name] = text;
        }

        return headers ?? (IReadOnlyDictionary<string, string>)ReadOnlyDictionary<string, string>.Empty;
    }
}