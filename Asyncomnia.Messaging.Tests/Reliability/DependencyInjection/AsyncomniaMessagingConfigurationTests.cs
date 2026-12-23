using Asyncomnia.Messaging.DependencyInjection;
using Asyncomnia.Messaging.DelayedPublishing;
using Asyncomnia.Messaging.Inbox;
using Asyncomnia.Messaging.Outbox;
using Asyncomnia.Messaging.Retention;
using Asyncomnia.Messaging.Tests.TestDoubles.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;

namespace Asyncomnia.Messaging.Tests.Reliability.DependencyInjection;

public sealed class AsyncomniaMessagingConfigurationTests
{
    [Fact]
    public void AddAsyncomniaMessaging_WithReliabilityFeatures_AppliesAllConfiguration()
    {
        var services = new ServiceCollection();
        services.AddInboxStorageMocks();
        services.AddOutboxStorageMocks();
        services.AddDelayedStorageMocks();

        services.AddAsyncomniaMessaging(messaging =>
        {
            messaging.UseInbox(options =>
            {
                options.DuplicateDetectionWindow = TimeSpan.FromHours(12);
            });

            messaging.UseOutbox(options =>
            {
                options.WorkerCount = 3;
            });

            messaging.UseDelayedPublishing(options =>
            {
                options.BatchSize = 75;
            });
        });

        using var provider = services.BuildServiceProvider();

        var inbox = provider.GetRequiredService<IOptions<InboxOptions>>().Value;
        var outbox = provider.GetRequiredService<IOptions<OutboxOptions>>().Value;
        var delayed = provider
            .GetRequiredService<IOptions<DelayedPublishingOptions>>()
            .Value;

        Assert.Equal(TimeSpan.FromHours(12), inbox.DuplicateDetectionWindow);
        Assert.Equal(3, outbox.WorkerCount);
        Assert.Equal(75, delayed.BatchSize);

        var cleanups = provider.GetServices<IRetentionOptions>().Distinct().ToArray();
        Assert.Equal(2, cleanups.Length);
        Assert.Contains(cleanups, cleanup => ReferenceEquals(cleanup, inbox));
        Assert.Contains(cleanups, cleanup => ReferenceEquals(cleanup, outbox));
        Assert.Single(services, descriptor =>
            descriptor.ServiceType == typeof(IHostedService) &&
            descriptor.ImplementationType == typeof(RetentionBackgroundService));
    }
}
