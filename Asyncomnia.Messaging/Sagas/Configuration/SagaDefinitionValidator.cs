using Asyncomnia.Messaging.Sagas.Persistence;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace Asyncomnia.Messaging.Sagas;

internal sealed class SagaDefinitionValidator<TSagaInstance>(SagaDefinition<TSagaInstance> definition, IServiceProviderIsService services)
    : IValidateOptions<SagaOptions> where TSagaInstance : AsyncomniaSagaInstance
{
    public ValidateOptionsResult Validate(string? name, SagaOptions options)
    {
        var failures = new List<string>();

        if (!services.IsService(typeof(ISagaRepository<TSagaInstance>)))
        {
            failures.Add($"Saga '{definition.SagaName}' storage is not configured. Register a saga repository, for example by calling UseSqlServer(...).");
        }

        if (definition.DataVersion < 1)
        {
            failures.Add($"Saga '{definition.SagaName}' data version must be greater than or equal to 1.");

            return ValidateOptionsResult.Fail(failures);
        }

        var fromVersions = definition.Upcasters
            .Select(upcaster => upcaster.FromVersion)
            .ToArray();

        var invalidVersions = fromVersions
            .Where(version =>
                version < 1 ||
                version >= definition.DataVersion)
            .Distinct()
            .Order()
            .ToArray();

        if (invalidVersions.Length > 0)
        {
            failures.Add(
                $"Saga '{definition.SagaName}' contains upcasters with invalid source versions: " +
                $"{string.Join(", ", invalidVersions)}. " +
                $"Source version must be lower than the current data version.");
        }

        var duplicatedVersions = fromVersions
            .GroupBy(version => version)
            .Where(group => group.Count() > 1)
            .Select(group => group.Key)
            .Order()
            .ToArray();

        if (duplicatedVersions.Length > 0)
        {
            failures.Add($"Saga '{definition.SagaName}' contains multiple upcasters for source versions: {string.Join(", ", duplicatedVersions)}.");
        }

        var configuredVersions = fromVersions.ToHashSet();

        var missingVersions = Enumerable
            .Range(1, definition.DataVersion - 1)
            .Where(version => !configuredVersions.Contains(version))
            .ToArray();

        if (missingVersions.Length > 0)
        {
            failures.Add($"Saga '{definition.SagaName}' is missing upcasters for source versions: {string.Join(", ", missingVersions)}.");
        }

        return failures.Count == 0
            ? ValidateOptionsResult.Success
            : ValidateOptionsResult.Fail(failures);
    }
}
