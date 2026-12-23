using Asyncomnia.Messaging.RabbitMQ.Infrastructure.Amqp.Publishing;
using RabbitMQ.Client;

namespace Asyncomnia.Messaging.RabbitMQ.Consumer.DeadLettering;

internal interface IRabbitMqDeadLetterPublisher
{
    Task PublishAsync(RabbitMqConsumeContext context, string reason, Exception? exception, CancellationToken token = default);
}

internal sealed class RabbitMqDeadLetterPublisher(IRabbitMqPublisher rabbitMqPublisher,
    RabbitMqDeadLetterRouteResolver routeResolver, TimeProvider timeProvider) 
    : IRabbitMqDeadLetterPublisher
{
    internal const string ReasonHeader = "x-asyncomnia-dead-letter-reason";
    internal const string FailedAtHeader = "x-asyncomnia-failed-at";
    internal const string ExceptionTypeHeader = "x-asyncomnia-exception-type";
    internal const string ExceptionMessageHeader = "x-asyncomnia-exception-message";
    internal const string ExceptionStackTraceHeader = "x-asyncomnia-exception-stacktrace";

    private const int MaxExceptionMessageLength = 1000;
    private const int MaxStackTraceLength = 4000;

    private readonly IRabbitMqPublisher _rabbitMqPublisher = rabbitMqPublisher
        ?? throw new ArgumentNullException(nameof(rabbitMqPublisher));

    private readonly RabbitMqDeadLetterRouteResolver _routeResolver = routeResolver
        ?? throw new ArgumentNullException(nameof(routeResolver));

    private readonly TimeProvider _timeProvider = timeProvider
        ?? throw new ArgumentNullException(nameof(timeProvider));

    public async Task PublishAsync(RabbitMqConsumeContext context, string reason, Exception? exception, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentException.ThrowIfNullOrWhiteSpace(reason);

        token.ThrowIfCancellationRequested();

        var route = _routeResolver.Resolve(context.QueueName);

        var properties = new BasicProperties(context.Properties)
        {
            Headers = CreateHeaders(context.Properties.Headers, reason, exception),
            Expiration = null // remove per-message TTL so after publication to DLQ it will not disappear :D 
        };

        await _rabbitMqPublisher.PublishAsync(
            exchange: route.ExchangeName,
            routingKey: route.RoutingKey,
            mandatory: true,
            properties: properties,
            body: context.Body,
            token);
    }

    private Dictionary<string, object?> CreateHeaders(IDictionary<string, object?>? source, string reason, Exception? exception)
    {
        var headers = source is null ? new Dictionary<string, object?>() : new Dictionary<string, object?>(source);

        headers[ReasonHeader] = reason;
        headers[FailedAtHeader] = _timeProvider.GetUtcNow().ToString("O");

        // A message moved back from DLQ may still carry details of its previous failure
        headers.Remove(ExceptionTypeHeader);
        headers.Remove(ExceptionMessageHeader);
        headers.Remove(ExceptionStackTraceHeader);

        if (exception is not null)
        {
            headers[ExceptionTypeHeader] = exception.GetType().FullName;
            headers[ExceptionMessageHeader] = Truncate(exception.Message, MaxExceptionMessageLength);
            headers[ExceptionStackTraceHeader] = Truncate(exception.ToString(), MaxStackTraceLength);
        }

        return headers;
    }

    private static string Truncate(string value, int maxLength)
        => value.Length <= maxLength ? value : value[..maxLength];
}
