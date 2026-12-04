using Asyncomnia.Messaging.Outbox;
using Asyncomnia.Messaging.Outbox.Processing;
using Asyncomnia.Messaging.Retention;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;

namespace Asyncomnia.Messaging.DependencyInjection;

internal static class OutboxProcessingServiceCollectionExtensions
{
    public static IServiceCollection AddOutboxProcessing(this IServiceCollection services)
    {
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<OutboxOptions>, OutboxOptionsValidator>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<OutboxOptions>, OutboxStorageOptionsValidator>());
        services.AddOptions<OutboxOptions>().ValidateOnStart();

        services.TryAddScoped<OutboxBatchProcessor>();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, OutboxBackgroundJob>());

        services.AddRetention<OutboxOptions>();

        return services;
    }
}
