using System.Collections.ObjectModel;

namespace Asyncomnia.Messaging;

public sealed record MessageMetadata
{
    public Guid MessageId { get; }
    public Guid? CorrelationId { get; init; }
    public DateTimeOffset CreatedAt { get; }
    public IReadOnlyDictionary<string, string> Headers { get; init; } = ReadOnlyDictionary<string, string>.Empty;

    public MessageMetadata(Guid messageId, DateTimeOffset createdAt)
    {
        if (messageId == Guid.Empty)
        {
            throw new ArgumentException("Message ID cannot be empty", nameof(messageId));
        }

        MessageId = messageId;
        CreatedAt = createdAt;
    }
}