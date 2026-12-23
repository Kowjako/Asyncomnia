using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace Asyncomnia.Messaging.Inbox;

internal sealed class InboxStorageOptionsValidator(IServiceProviderIsService serviceProviderIsService) : IValidateOptions<InboxOptions>
{
    public ValidateOptionsResult Validate(string? name, InboxOptions options)
    {
        if (!serviceProviderIsService.IsService(typeof(IInboxWriter)))
        {
            return ValidateOptionsResult.Fail("Inbox storage is not configured. Register a storage provider, for example by calling UseSqlServer(...).");
        }

        if (!serviceProviderIsService.IsService(typeof(IInboundTransaction)))
        {
            return ValidateOptionsResult.Fail("Inbox requires a transaction shared with message handlers. Call UseAdoNet<TTransaction>() or UseEntityFrameworkCore<TDbContext>() in UseSqlServer(...).");
        }

        if (options.CleanupEnabled && !serviceProviderIsService.IsService(typeof(IInboxCleanupStore)))
        {
            return ValidateOptionsResult.Fail("Inbox cleanup is enabled, but the configured storage provider does not support it. Register an IInboxCleanupStore implementation or disable inbox cleanup.");
        }

        return ValidateOptionsResult.Success;
    }
}
