using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;

namespace Asyncomnia.Messaging.Retention;

internal static class RetentionServiceCollectionExtensions
{
    internal static void AddRetention<TOptions>(this IServiceCollection services) where TOptions : class, IRetentionOptions
    {
        services.AddSingleton<IRetentionOptions>(_  => _.GetRequiredService<IOptions<TOptions>>().Value);

        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, RetentionBackgroundService>());
    }
}