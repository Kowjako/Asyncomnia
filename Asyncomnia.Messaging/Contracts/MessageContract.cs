namespace Asyncomnia.Messaging.Contracts;

internal enum MessageKind
{
    Event,
    Command
}

// Stable identity of a message on the wire and in storage: "{events|commands}/{group}/{name}"
internal sealed record MessageContract(MessageKind Kind, string Group, string Name)
{
    private const string EventsSegment = "events";
    private const string CommandsSegment = "commands";

    public string KindSegment => Kind == MessageKind.Event ? EventsSegment : CommandsSegment;

    public string Id => $"{KindSegment}/{Group}/{Name}";

    // Used where only the stored identifier is known (outbox, delayed messages)
    public static MessageContract Parse(string id)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(id);

        var parts = id.Split('/');

        if (parts.Length != 3 || parts.Any(string.IsNullOrWhiteSpace))
        {
            throw new FormatException($"Invalid message contract '{id}'. Expected '{{events|commands}}/{{group}}/{{name}}'.");
        }

        var kind = parts[0] switch
        {
            EventsSegment => MessageKind.Event,
            CommandsSegment => MessageKind.Command,
            _ => throw new FormatException($"Invalid message kind '{parts[0]}' in message contract '{id}'.")
        };

        return new MessageContract(kind, parts[1], parts[2]);
    }
}