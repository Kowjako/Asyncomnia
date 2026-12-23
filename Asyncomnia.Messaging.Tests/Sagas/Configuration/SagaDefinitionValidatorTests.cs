using Asyncomnia.Messaging.Sagas;
using Asyncomnia.Messaging.Sagas.Persistence;
using Microsoft.Extensions.DependencyInjection;

namespace Asyncomnia.Messaging.Tests.Sagas.Configuration;

public sealed class SagaDefinitionValidatorTests
{
    [Fact]
    public void Validate_WhenCurrentVersionIsOneAndNoUpcastersExist_ReturnsSuccess()
    {
        var validator = CreateValidator(1);

        var result = validator.Validate(null, new SagaOptions());

        Assert.True(result.Succeeded);
    }

    [Fact]
    public void Validate_WhenCurrentVersionIsLessThanOne_ReturnsFailure()
    {
        var validator = CreateValidator(0);

        var result = validator.Validate(null, new SagaOptions());

        Assert.True(result.Failed);
        var failure = Assert.Single(result.Failures);
        Assert.Contains("greater than or equal to 1", failure);
    }

    [Fact]
    public void Validate_WhenContinuousChainExists_ReturnsSuccess()
    {
        var validator = CreateValidator(3, new StubUpcaster(2), new StubUpcaster(1));

        var result = validator.Validate(null, new SagaOptions());

        Assert.True(result.Succeeded);
    }

    [Fact]
    public void Validate_WhenChainContainsGap_ReturnsMissingVersionFailure()
    {
        var validator = CreateValidator(3, new StubUpcaster(1));

        var result = validator.Validate(null, new SagaOptions());

        Assert.True(result.Failed);
        Assert.Contains(result.Failures, failure =>
            failure.Contains("missing upcasters") && failure.Contains("2"));
    }

    [Fact]
    public void Validate_WhenSourceVersionIsDuplicated_ReturnsDuplicateFailure()
    {
        var validator = CreateValidator(2, new StubUpcaster(1), new StubUpcaster(1));

        var result = validator.Validate(null, new SagaOptions());

        Assert.True(result.Failed);
        Assert.Contains(result.Failures, failure =>
            failure.Contains("multiple upcasters") && failure.Contains("1"));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(2)]
    [InlineData(3)]
    public void Validate_WhenSourceVersionIsOutsideSupportedRange_ReturnsInvalidVersionFailure(
        int fromVersion)
    {
        var validator = CreateValidator(2, new StubUpcaster(fromVersion));

        var result = validator.Validate(null, new SagaOptions());

        Assert.True(result.Failed);
        Assert.Contains(result.Failures, failure =>
            failure.Contains("invalid source versions") && failure.Contains(fromVersion.ToString()));
    }

    [Fact]
    public void Validate_WhenSagaRepositoryIsNotRegistered_ReturnsFailureWithSagaName()
    {
        var definition = new SagaDefinition<TestSagaInstance>("tests/orders", 1, []);
        var validator = new SagaDefinitionValidator<TestSagaInstance>(definition, new StubServiceProviderIsService(registered: false));

        var result = validator.Validate(null, new SagaOptions());

        Assert.True(result.Failed);
        var failure = Assert.Single(result.Failures);
        Assert.Contains("tests/orders", failure);
        Assert.Contains("storage is not configured", failure);
    }

    private static SagaDefinitionValidator<TestSagaInstance> CreateValidator(
        int dataVersion,
        params ISagaUpcaster<TestSagaInstance>[] upcasters)
    {
        var definition = new SagaDefinition<TestSagaInstance>(
            "tests/orders",
            dataVersion,
            upcasters);
        return new SagaDefinitionValidator<TestSagaInstance>(definition, new StubServiceProviderIsService(registered: true));
    }

    private sealed class StubServiceProviderIsService(bool registered) : IServiceProviderIsService
    {
        public bool IsService(Type serviceType)
        {
            return registered && serviceType == typeof(ISagaRepository<TestSagaInstance>);
        }
    }

    private sealed class StubUpcaster(int fromVersion) : ISagaUpcaster<TestSagaInstance>
    {
        public int FromVersion => fromVersion;

        public SagaInstanceSnapshot Upcast(SagaInstanceSnapshot snapshot)
        {
            return snapshot;
        }
    }

    private sealed class TestSagaInstance : AsyncomniaSagaInstance;
}
