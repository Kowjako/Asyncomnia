using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace Asyncomnia.Messaging.DelayedPublishing;

internal sealed class DelayedPublishingOptionsValidator(IServiceProviderIsService serviceProviderIsService) : IValidateOptions<DelayedPublishingOptions>
{
    public ValidateOptionsResult Validate(string? name, DelayedPublishingOptions options)
    {
        if (options.BatchSize <= 0)
        {
            return ValidateOptionsResult.Fail("DelayedPublishingOptions:BatchSize must be greater than zero");
        }

        if (options.PollingInterval <= TimeSpan.Zero)
        {
            return ValidateOptionsResult.Fail("DelayedPublishingOptions:PollingInterval must be greater than zero");
        }

        if (!serviceProviderIsService.IsService(typeof(IDelayedMessageWriter)) ||
            !serviceProviderIsService.IsService(typeof(IDelayedMessageStore)))
        {
            return ValidateOptionsResult.Fail("Delayed publishing storage is not configured. Register a storage provider, for example by calling UseSqlServer(...).");
        }

        return ValidateOptionsResult.Success;
    }
}
