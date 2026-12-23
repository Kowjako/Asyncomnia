namespace Asyncomnia.Messaging;

public sealed record MessageDispatchOptions
{
    public Guid? CorrelationId { get; init; }
    public IReadOnlyDictionary<string, string>? Headers { get; init; }
}