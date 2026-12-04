using Asyncomnia.Messaging.Outbound;
using Asyncomnia.Messaging.Outbox;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Asyncomnia.Messaging.DependencyInjection;

public static class OutboxBuilderExtensions
{
    public static AsyncomniaMessagingBuilder UseOutbox(this AsyncomniaMessagingBuilder builder, Action<OutboxOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(builder);

        builder.Services.RemoveAll<IOutboundMessagePipeline>();
        builder.Services.TryAddScoped<OutboxMessagePipeline>();
        builder.Services.AddScoped<IOutboundMessagePipeline>(_ => _.GetRequiredService<OutboxMessagePipeline>());

        builder.Services.AddOutboxProcessing();

        if (configure is not null)
        {
            builder.Services.Configure(configure);
        }

        return builder;
    }
}
