using Asyncomnia.Messaging.RabbitMQ.Infrastructure.Amqp.Connection;
using Microsoft.Extensions.Options;

namespace Asyncomnia.Messaging.RabbitMQ;

internal sealed class RabbitMqOptionsValidator : IValidateOptions<RabbitMqOptions>
{
    public ValidateOptionsResult Validate(string? name, RabbitMqOptions options)
    {
        if (!Uri.TryCreate(options.ConnectionString, UriKind.Absolute, out var connectionUri))
        {
            return ValidateOptionsResult.Fail("RabbitMqOptions:ConnectionString must be a valid absolute URI");
        }

        if (!connectionUri.Scheme.Equals("amqp", StringComparison.OrdinalIgnoreCase) &&
            !connectionUri.Scheme.Equals("amqps", StringComparison.OrdinalIgnoreCase))
        {
            return ValidateOptionsResult.Fail("RabbitMqOptions:ConnectionString must use the amqp or amqps scheme");
        }

        if (!Enum.IsDefined(options.DefaultQueueType))
        {
            return ValidateOptionsResult.Fail("RabbitMqOptions:DefaultQueueType is invalid");
        }

        if (options.PublisherChannelCount <= 0)
        {
            return ValidateOptionsResult.Fail("RabbitMqOptions:PublisherChannelCount must be greater than 0");
        }

        if (options.UnroutableQueueMaxLength <= 0)
        {
            return ValidateOptionsResult.Fail("RabbitMqOptions:UnroutableQueueMaxLength must be greater than 0");
        }

        if (options.UnroutableQueueMaxLengthBytes <= 0)
        {
            return ValidateOptionsResult.Fail("RabbitMqOptions:UnroutableQueueMaxLengthBytes must be greater than 0");
        }

        if (options.Heartbeat < TimeSpan.Zero)
        {
            return ValidateOptionsResult.Fail("RabbitMqOptions:Heartbeat cannot be negative");
        }

        if (options.ClusterHosts.Any(host => Uri.CheckHostName(host) == UriHostNameType.Unknown))
        {
            return ValidateOptionsResult.Fail("RabbitMqOptions:ClusterHosts must contain only valid host names or IP addresses");
        }

        // Builds the factory without connecting, so invalid TLS / authentication combinations fail at startup
        try
        {
            RabbitMqConnectionFactoryBuilder.Create(options);
        }
        catch (InvalidOperationException exception)
        {
            return ValidateOptionsResult.Fail(exception.Message);
        }

        return ValidateOptionsResult.Success;
    }
}