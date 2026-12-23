using Asyncomnia.Messaging.DependencyInjection;
using Asyncomnia.Messaging.Inbox;
using Asyncomnia.Messaging.Outbox;
using Asyncomnia.Messaging.Retention;
using Asyncomnia.Messaging.Sagas;
using Asyncomnia.Messaging.Sagas.Persistence;
using Asyncomnia.Messaging.Tests.Sagas.TestDoubles;
using Asyncomnia.Messaging.Tests.TestDoubles.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Moq;

namespace Asyncomnia.Messaging.Tests.Sagas.Configuration;

public sealed class SagaOptionsValidatorTests
{
    [Fact]
    public void Validate_WithoutInboxAndOutbox_ReturnsBothFailures()
    {
        var validator = new SagaOptionsValidator(new StubServiceProviderIsService(typeof(ISagaCleanupStore)), []);

        var result = validator.Validate(null, new SagaOptions());

        Assert.True(result.Failed);
        Assert.Equal(2, result.Failures.Count());
        Assert.Contains(result.Failures, failure => failure.Contains("UseInbox()"));
        Assert.Contains(result.Failures, failure => failure.Contains("UseOutbox()"));
    }

    [Fact]
    public void Validate_WithOnlyInbox_ReturnsOutboxFailure()
    {
        var services = new StubServiceProviderIsService(typeof(ISagaCleanupStore), typeof(InboxMessagePipeline));
        var validator = new SagaOptionsValidator(services, []);

        var result = validator.Validate(null, new SagaOptions());

        Assert.True(result.Failed);
        var failure = Assert.Single(result.Failures);
        Assert.Contains("UseOutbox()", failure);
    }

    [Fact]
    public void Validate_WithOnlyOutbox_ReturnsInboxFailure()
    {
        var services = new StubServiceProviderIsService(typeof(ISagaCleanupStore), typeof(OutboxMessagePipeline));
        var validator = new SagaOptionsValidator(services, []);

        var result = validator.Validate(null, new SagaOptions());

        Assert.True(result.Failed);
        var failure = Assert.Single(result.Failures);
        Assert.Contains("UseInbox()", failure);
    }

    [Fact]
    public void Validate_WithInboxAndOutbox_ReturnsSuccess()
    {
        var services = new StubServiceProviderIsService(
            typeof(ISagaCleanupStore),
            typeof(InboxMessagePipeline),
            typeof(OutboxMessagePipeline));
        var validator = new SagaOptionsValidator(services, []);

        var result = validator.Validate(null, new SagaOptions());

        Assert.True(result.Succeeded);
    }

    [Fact]
    public void Validate_WhenFinalizedSagaRetentionIsNotPositive_ReturnsFailure()
    {
        var validator = CreateValidatorWithRequiredFeatures();
        var options = new SagaOptions
        {
            FinalizedSagaRetention = TimeSpan.Zero
        };

        var result = validator.Validate(null, options);

        Assert.True(result.Failed);
        Assert.Contains(
            "SagaOptions:FinalizedSagaRetention must be greater than zero",
            result.Failures);
    }

    [Fact]
    public void Validate_WhenCleanupBatchSizeIsNotPositive_ReturnsFailure()
    {
        var validator = CreateValidatorWithRequiredFeatures();
        var options = new SagaOptions
        {
            CleanupBatchSize = 0
        };

        var result = validator.Validate(null, options);

        Assert.True(result.Failed);
        Assert.Contains(
            "SagaOptions:CleanupBatchSize must be greater than zero",
            result.Failures);
    }

    [Fact]
    public void Validate_WhenCleanupIntervalIsNotPositive_ReturnsFailure()
    {
        var validator = CreateValidatorWithRequiredFeatures();
        var options = new SagaOptions
        {
            CleanupInterval = TimeSpan.Zero
        };

        var result = validator.Validate(null, options);

        Assert.True(result.Failed);
        Assert.Contains(
            "SagaOptions:CleanupInterval must be greater than zero",
            result.Failures);
    }

    [Fact]
    public void Validate_WhenCleanupIsEnabledWithoutCleanupStore_ReturnsFailure()
    {
        var validator = new SagaOptionsValidator(
            new StubServiceProviderIsService(typeof(InboxMessagePipeline), typeof(OutboxMessagePipeline)),
            []);

        var result = validator.Validate(null, new SagaOptions());

        Assert.True(result.Failed);
        Assert.Contains("ISagaCleanupStore", Assert.Single(result.Failures));
    }

    [Fact]
    public void Validate_WhenCleanupIsDisabled_DoesNotRequireCleanupStore()
    {
        var validator = new SagaOptionsValidator(
            new StubServiceProviderIsService(typeof(InboxMessagePipeline), typeof(OutboxMessagePipeline)),
            []);

        var result = validator.Validate(null, new SagaOptions { CleanupEnabled = false });

        Assert.True(result.Succeeded);
    }

    [Fact]
    public void Validate_WhenDifferentSagaTypesUseSameName_ReturnsFailure()
    {
        var services = new StubServiceProviderIsService(
            typeof(ISagaCleanupStore),
            typeof(InboxMessagePipeline),
            typeof(OutboxMessagePipeline));
        ISagaDefinition[] definitions =
        [
            new StubSagaDefinition("orders/submission"),
            new StubSagaDefinition("orders/submission")
        ];
        var validator = new SagaOptionsValidator(services, definitions);

        var result = validator.Validate(null, new SagaOptions());

        Assert.True(result.Failed);
        var failure = Assert.Single(result.Failures);
        Assert.Contains("orders/submission", failure);
        Assert.Contains("duplicated names", failure);
    }

    [Fact]
    public void RegisteredSaga_WithoutInboxAndOutbox_StartupValidationThrowsOptionsValidationException()
    {
        var services = new ServiceCollection();
        services.AddSagaStorageMocks<TestSagaInstance>();
        new AsyncomniaMessagingBuilder(services)
            .RegisterAsyncomniaSaga<MinimalStateMachine, TestSagaInstance>("tests/minimal");
        using var provider = services.BuildServiceProvider();
        var startupValidator = provider.GetRequiredService<IStartupValidator>();

        var exception = Assert.Throws<OptionsValidationException>(() =>
            startupValidator.Validate());

        Assert.Equal(2, exception.Failures.Count());
        Assert.Contains(exception.Failures, failure => failure.Contains("UseInbox()"));
        Assert.Contains(exception.Failures, failure => failure.Contains("UseOutbox()"));
    }

    [Fact]
    public void RegisteredSaga_WithInboxAndOutbox_StartupValidationSucceeds()
    {
        var services = new ServiceCollection();
        services.AddInboxStorageMocks();
        services.AddOutboxStorageMocks();
        services.AddSagaStorageMocks<TestSagaInstance>();
        services.AddAsyncomniaMessaging()
            .UseInbox()
            .UseOutbox()
            .RegisterAsyncomniaSaga<MinimalStateMachine, TestSagaInstance>("tests/minimal");
        using var provider = services.BuildServiceProvider();
        var startupValidator = provider.GetRequiredService<IStartupValidator>();

        var exception = Record.Exception(startupValidator.Validate);

        Assert.Null(exception);
        var retentionOptions = Assert.Single(provider.GetServices<IRetentionOptions>().OfType<SagaOptions>());
        Assert.Same(provider.GetRequiredService<IOptions<SagaOptions>>().Value, retentionOptions);
    }

    [Fact]
    public void RegisteredSaga_WithInboxAndDelayedPublishing_StillRequiresOutboxPipeline()
    {
        var services = new ServiceCollection();
        services.AddSagaStorageMocks<TestSagaInstance>();
        services.AddAsyncomniaMessaging()
            .UseInbox()
            .UseDelayedPublishing()
            .RegisterAsyncomniaSaga<MinimalStateMachine, TestSagaInstance>("tests/minimal");
        using var provider = services.BuildServiceProvider();

        var exception = Assert.Throws<OptionsValidationException>(() =>
            provider.GetRequiredService<IOptions<SagaOptions>>().Value);

        Assert.Contains("UseOutbox()", Assert.Single(exception.Failures));
    }

    private sealed class StubServiceProviderIsService(params Type[] registeredServices)
        : IServiceProviderIsService
    {
        private readonly HashSet<Type> _registeredServices = registeredServices.ToHashSet();

        public bool IsService(Type serviceType)
        {
            return _registeredServices.Contains(serviceType);
        }
    }

    private static SagaOptionsValidator CreateValidatorWithRequiredFeatures()
    {
        return new SagaOptionsValidator(
            new StubServiceProviderIsService(
                typeof(ISagaCleanupStore),
                typeof(InboxMessagePipeline),
                typeof(OutboxMessagePipeline)),
            []);
    }

    private sealed record StubSagaDefinition(string SagaName) : ISagaDefinition
    {
        public int DataVersion => 1;
    }

    private sealed class MinimalStateMachine : AsyncomniaStateMachine<TestSagaInstance>
    {
        public MinimalStateMachine()
        {
            Event<TestEvent>(configuration =>
                configuration.CorrelateById(message => message.SagaId));
        }
    }
}
