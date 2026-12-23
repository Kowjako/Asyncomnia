using Asyncomnia.Messaging.DependencyInjection;
using Asyncomnia.Messaging.Inbox;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Moq;

namespace Asyncomnia.Messaging.Tests.Reliability.Inbox;

public sealed class InboxOptionsTests
{
    [Fact]
    public void UseInbox_WithoutConfiguration_UsesDefaultOptions()
    {
        using var provider = CreateProvider();

        var options = provider.GetRequiredService<IOptions<InboxOptions>>().Value;

        Assert.Equal(TimeSpan.FromMinutes(30), options.DuplicateDetectionWindow);
        Assert.Equal(100, options.CleanupBatchSize);
        Assert.Equal(TimeSpan.FromSeconds(10), options.CleanupInterval);
        Assert.True(options.CleanupEnabled);
    }

    [Fact]
    public void UseInbox_WithConfiguration_UsesConfiguredOptions()
    {
        using var provider = CreateProvider(options =>
        {
            options.DuplicateDetectionWindow = TimeSpan.FromHours(2);
            options.ConfigureCleanup(
                TimeSpan.FromMinutes(1),
                250);
            options.DisableCleanup();
        });

        var options = provider.GetRequiredService<IOptions<InboxOptions>>().Value;

        Assert.Equal(TimeSpan.FromHours(2), options.DuplicateDetectionWindow);
        Assert.Equal(250, options.CleanupBatchSize);
        Assert.Equal(TimeSpan.FromMinutes(1), options.CleanupInterval);
        Assert.False(options.CleanupEnabled);
    }

    [Fact]
    public void UseInbox_WhenDuplicateDetectionWindowIsNotPositive_ThrowsValidationException()
    {
        var exception = GetValidationException(options =>
            options.DuplicateDetectionWindow = TimeSpan.Zero);

        Assert.Contains(
            "InboxOptions:DuplicateDetectionWindow must be greater than zero",
            exception.Failures);
    }

    [Fact]
    public void UseInbox_WhenCleanupBatchSizeIsNotPositive_ThrowsValidationException()
    {
        var exception = GetValidationException(options =>
            options.ConfigureCleanup(options.CleanupInterval, 0));

        Assert.Contains(
            "InboxOptions:CleanupBatchSize must be greater than zero",
            exception.Failures);
    }

    [Fact]
    public void UseInbox_WhenCleanupIntervalIsNotPositive_ThrowsValidationException()
    {
        var exception = GetValidationException(options =>
            options.ConfigureCleanup(TimeSpan.Zero, options.CleanupBatchSize));

        Assert.Contains(
            "InboxOptions:CleanupInterval must be greater than zero",
            exception.Failures);
    }

    [Fact]
    public void UseInbox_WithoutStorageProvider_ThrowsValidationException()
    {
        var exception = GetValidationException(registerWriter: false);

        Assert.Contains(
            "Inbox storage is not configured. Register a storage provider, for example by calling UseSqlServer(...).",
            exception.Failures);
    }

    [Fact]
    public void UseInbox_WithoutInboundTransaction_ThrowsValidationException()
    {
        var exception = GetValidationException(registerTransaction: false);

        Assert.Contains(
            "Inbox requires a transaction shared with message handlers. Call UseAdoNet<TTransaction>() or UseEntityFrameworkCore<TDbContext>() in UseSqlServer(...).",
            exception.Failures);
    }

    [Fact]
    public void UseInbox_WithCleanupEnabledAndWithoutCleanupStore_ThrowsValidationException()
    {
        var exception = GetValidationException(registerCleanupStore: false);

        Assert.Contains(
            "Inbox cleanup is enabled, but the configured storage provider does not support it. Register an IInboxCleanupStore implementation or disable inbox cleanup.",
            exception.Failures);
    }

    [Fact]
    public void UseInbox_WithCleanupDisabled_DoesNotRequireCleanupStore()
    {
        using var provider = CreateProvider(options => options.DisableCleanup(), registerCleanupStore: false);

        var options = provider.GetRequiredService<IOptions<InboxOptions>>().Value;

        Assert.False(options.CleanupEnabled);
    }

    [Fact]
    public void ConfigureCleanup_EnablesCleanupAndSetsConfiguration()
    {
        var options = new InboxOptions();
        options.DisableCleanup();

        options.ConfigureCleanup(
            TimeSpan.FromMinutes(4),
            321);

        Assert.True(options.CleanupEnabled);
        Assert.Equal(TimeSpan.FromMinutes(4), options.CleanupInterval);
        Assert.Equal(321, options.CleanupBatchSize);
    }

    [Fact]
    public void DisableCleanup_DisablesCleanup()
    {
        var options = new InboxOptions();

        options.DisableCleanup();

        Assert.False(options.CleanupEnabled);
    }

    private static ServiceProvider CreateProvider(
        Action<InboxOptions>? configure = null,
        bool registerWriter = true,
        bool registerTransaction = true,
        bool registerCleanupStore = true)
    {
        var services = new ServiceCollection();

        if (registerWriter)
        {
            services.AddSingleton(Mock.Of<IInboxWriter>());
        }

        if (registerTransaction)
        {
            services.AddSingleton(Mock.Of<IInboundTransaction>());
        }

        if (registerCleanupStore)
        {
            services.AddSingleton(Mock.Of<IInboxCleanupStore>());
        }

        var builder = services.AddAsyncomniaMessaging();

        if (configure is null)
        {
            builder.UseInbox();
        }
        else
        {
            builder.UseInbox(configure);
        }

        return services.BuildServiceProvider();
    }

    private static OptionsValidationException GetValidationException(
        Action<InboxOptions>? configure = null,
        bool registerWriter = true,
        bool registerTransaction = true,
        bool registerCleanupStore = true)
    {
        using var provider = CreateProvider(configure, registerWriter, registerTransaction, registerCleanupStore);
        var options = provider.GetRequiredService<IOptions<InboxOptions>>();

        return Assert.Throws<OptionsValidationException>(() =>
        {
            _ = options.Value;
        });
    }
}
