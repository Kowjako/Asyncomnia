namespace Asyncomnia.Messaging.Handlers;

/// <summary>
/// Filter executed before message handlers, inside the processing scope and inbox transaction.
/// Register it for a single message type, or as an open generic type to run it for all messages.
/// </summary>
/// <typeparam name="TMessage">Type of the consumed message.</typeparam>
public interface IConsumeFilter<TMessage> where TMessage : class, IMessage
{
    /// <summary>
    /// Executes the filter. Call <paramref name="next"/> to continue processing, skip it to acknowledge
    /// the message without invoking handlers, or throw <see cref="PermanentMessageException"/> to reject it without retries.
    /// </summary>
    Task InvokeAsync(MessageEnvelope<TMessage> envelope, Func<Task> next, CancellationToken token);
}