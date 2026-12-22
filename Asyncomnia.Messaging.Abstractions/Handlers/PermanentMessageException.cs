namespace Asyncomnia.Messaging.Handlers;

/// <summary>
/// Signals that processing of a message will never succeed (e.g. validation failure).
/// The message is not retried in memory nor by the broker, it is dead-lettered immediately.
/// </summary>
public class PermanentMessageException : Exception
{
    /// <summary>Creates the exception.</summary>
    public PermanentMessageException(string message) : base(message) { }

    /// <summary>Creates the exception with an inner exception.</summary>
    public PermanentMessageException(string message, Exception innerException) : base(message, innerException) { }
}