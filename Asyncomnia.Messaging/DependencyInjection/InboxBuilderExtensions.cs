using Asyncomnia.Messaging.Inbound;
using Asyncomnia.Messaging.Inbox;
using Asyncomnia.Messaging.Retention;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;

namespace Asyncomnia.Messaging.DependencyInjection;

public static class InboxBuilderExtensions
{
    public static AsyncomniaMessagingBuilder UseInbox(this AsyncomniaMessagingBuilder builder, Action<InboxOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(builder);

        // Cleanup IInboundMessagePipeline registration which comes from AddAsyncomniaMessaging()
        builder.Services.RemoveAll<IInboundMessagePipeline>();
        builder.Services.TryAddScoped<HandlerMessagePipeline>();

        builder.Services.TryAddScoped<InboxMessagePipeline>();
        builder.Services.AddScoped<IInboundMessagePipeline>(_ => _.GetRequiredService<InboxMessagePipeline>());

        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<InboxOptions>, InboxOptionsValidator>());
        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<InboxOptions>, InboxStorageOptionsValidator>());

        var optionsBuilder = builder.Services.AddOptions<InboxOptions>();

        if (configure is not null)
        {
            optionsBuilder.Configure(configure);
        }

        optionsBuilder.ValidateOnStart();

        builder.Services.AddRetention<InboxOptions>();

        return builder;
    }
}
