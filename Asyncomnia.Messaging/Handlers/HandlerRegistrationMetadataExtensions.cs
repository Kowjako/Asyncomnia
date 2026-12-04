using Asyncomnia.Messaging.Inbound;
using Microsoft.Extensions.DependencyInjection;

namespace Asyncomnia.Messaging.Handlers;

internal static class HandlerRegistrationMetadataExtensions
{
    public static void TryAddMessageDispatchDescriptor(this IServiceCollection services, MessageDispatchDescriptor descriptor)
    {
        ArgumentNullException.ThrowIfNull(descriptor);

        if (services.Any(x => x.ServiceType == typeof(MessageDispatchDescriptor) &&
                              x.ImplementationInstance is MessageDispatchDescriptor r &&
                              r.MessageType == descriptor.MessageType))
        {
            return;
        }

        services.AddSingleton(descriptor);
    }
}