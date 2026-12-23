using Asyncomnia.Messaging.Inbox;
using Asyncomnia.Messaging.Outbox;
using Asyncomnia.Messaging.Sagas.Persistence;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace Asyncomnia.Messaging.Sagas;

internal sealed class SagaOptionsValidator(IServiceProviderIsService services, IEnumerable<ISagaDefinition> sagaDefinitions) : IValidateOptions<SagaOptions>
{
    public ValidateOptionsResult Validate(string? name, SagaOptions options)
    {
        var failures = new List<string>();

        if (!services.IsService(typeof(InboxMessagePipeline)))
        {
            failures.Add("Asyncomnia sagas require Inbox processing. Call UseInbox() when configuring Asyncomnia Messaging.");
        }

        if (!services.IsService(typeof(OutboxMessagePipeline)))
        {
            failures.Add("Asyncomnia sagas require Outbox processing. Call UseOutbox() when configuring Asyncomnia Messaging.");
        }

        if (options.CleanupEnabled && !services.IsService(typeof(ISagaCleanupStore)))
        {
            failures.Add("Saga cleanup is enabled, but the configured storage provider does not support it. Register an ISagaCleanupStore implementation or disable saga cleanup.");
        }

        if (options.FinalizedSagaRetention <= TimeSpan.Zero)
        {
            failures.Add("SagaOptions:FinalizedSagaRetention must be greater than zero");
        }

        if (options.CleanupBatchSize <= 0)
        {
            failures.Add("SagaOptions:CleanupBatchSize must be greater than zero");
        }

        if (options.CleanupInterval <= TimeSpan.Zero)
        {
            failures.Add("SagaOptions:CleanupInterval must be greater than zero");
        }

        var duplicatedNames = sagaDefinitions.GroupBy(x => x.SagaName, StringComparer.Ordinal)
            .Where(g => g.Count() > 1)
            .Select(g => g.Key)
            .ToArray();

        if (duplicatedNames.Any())
        {
            failures.Add($"Cannot register sagas with duplicated names: {string.Join(',', duplicatedNames)}");
        }

        return failures.Count == 0 ? ValidateOptionsResult.Success : ValidateOptionsResult.Fail(failures);
    }
}
