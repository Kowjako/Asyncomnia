namespace Asyncomnia.Messaging;

/// <summary>
/// Declares the stable contract of a message. Together with the message kind (event or command)
/// the group and name form the contract identifier used on the wire and in storage,
/// e.g. <c>events/clients/client-created</c>. Renaming or moving the CLR type does not change it.
/// </summary>
[AttributeUsage(AttributeTargets.Class, AllowMultiple = false, Inherited = false)]
public sealed class MessageContractAttribute : Attribute
{
    /// <summary>Declares the message contract.</summary>
    /// <param name="group">Group of related messages, e.g. <c>clients</c>. For RabbitMQ it selects the exchange.</param>
    /// <param name="name">Name of the message within the group, e.g. <c>client-created</c>. For RabbitMQ it is the routing key.</param>
    public MessageContractAttribute(string group, string name)
    {
        Group = Validate(group, nameof(group));
        Name = Validate(name, nameof(name));
    }

    /// <summary>Group of related messages.</summary>
    public string Group { get; }

    /// <summary>Name of the message within the group.</summary>
    public string Name { get; }

    private static string Validate(string value, string parameterName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(value, parameterName);

        // '/' is not allowed, it separates kind, group and name in the contract identifier
        if (!value.All(c => char.IsAsciiLetterLower(c) || char.IsAsciiDigit(c) || c is '-' or '.' or '_'))
        {
            throw new ArgumentException(
                $"Message contract {parameterName} '{value}' can contain only lowercase ASCII letters, digits, '-', '.' and '_'.",
                parameterName);
        }

        return value;
    }
}