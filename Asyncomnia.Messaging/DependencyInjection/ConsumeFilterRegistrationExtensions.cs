using Asyncomnia.Messaging.Handlers;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Asyncomnia.Messaging.DependencyInjection;

public static class ConsumeFilterRegistrationExtensions
{
    // Filter for a single message type
    public static AsyncomniaMessagingBuilder RegisterConsumeFilter<TMessage, TFilter>(this AsyncomniaMessagingBuilder builder)
        where TMessage : class, IMessage
        where TFilter : class, IConsumeFilter<TMessage>
    {
        ArgumentNullException.ThrowIfNull(builder);

        builder.Services.TryAddEnumerable(ServiceDescriptor.Scoped<IConsumeFilter<TMessage>, TFilter>());
        return builder;
    }

    // Filter for all messages, e.g. RegisterConsumeFilter(typeof(LoggingFilter<>))
    public static AsyncomniaMessagingBuilder RegisterConsumeFilter(this AsyncomniaMessagingBuilder builder, Type openGenericFilterType)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(openGenericFilterType);

        var implementsFilter = openGenericFilterType.GetInterfaces()
            .Any(x => x.IsGenericType && x.GetGenericTypeDefinition() == typeof(IConsumeFilter<>));

        if (!openGenericFilterType.IsGenericTypeDefinition || !implementsFilter)
        {
            throw new ArgumentException(
                $"Type '{openGenericFilterType.FullName}' must be an open generic type implementing {typeof(IConsumeFilter<>).Name}.",
                nameof(openGenericFilterType));
        }

        builder.Services.TryAddEnumerable(ServiceDescriptor.Scoped(typeof(IConsumeFilter<>), openGenericFilterType));
        return builder;
    }
}