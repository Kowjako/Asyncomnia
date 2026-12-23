using Asyncomnia.Messaging.DependencyInjection;
using Asyncomnia.Messaging.Inbound;
using Asyncomnia.Messaging.Inbox;
using Asyncomnia.Messaging.Retention;
using Asyncomnia.Messaging.Tests.TestDoubles.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Moq;

namespace Asyncomnia.Messaging.Tests.Reliability.DependencyInjection;

public sealed class InboxBuilderExtensionsTests
{
    [Fact]
    public void UseInbox_ReturnsSameMessagingBuilderAndAppliesConfiguration()
    {
        var services = new ServiceCollection();
        services.AddInboxStorageMocks();
        var builder = services.AddAsyncomniaMessaging();
        InboxOptions? configuredOptions = null;

        var returnedBuilder = builder.UseInbox(options =>
        {
            configuredOptions = options;
            options.DuplicateDetectionWindow = TimeSpan.FromHours(3);
        });

        using var provider = services.BuildServiceProvider();
        var options = provider.GetRequiredService<IOptions<InboxOptions>>().Value;

        Assert.Same(builder, returnedBuilder);
        Assert.Same(options, configuredOptions);
        Assert.Same(options, Assert.Single(provider.GetServices<IRetentionOptions>()));
        Assert.Equal(TimeSpan.FromHours(3), options.DuplicateDetectionWindow);
    }

    [Fact]
    public void UseInbox_ReplacesDefaultInboundPipelineAndRegistersHandlerPipeline()
    {
        var services = new ServiceCollection();
        services.AddSingleton(Mock.Of<IInboxWriter>());
        services.AddSingleton(Mock.Of<IInboundTransaction>());
        var builder = services.AddAsyncomniaMessaging();

        builder.UseInbox();

        var pipelineRegistration = Assert.Single(
            services,
            descriptor => descriptor.ServiceType == typeof(IInboundMessagePipeline));
        Assert.Equal(ServiceLifetime.Scoped, pipelineRegistration.Lifetime);
        Assert.NotNull(pipelineRegistration.ImplementationFactory);

        var handlerPipelineRegistration = Assert.Single(
            services,
            descriptor => descriptor.ServiceType == typeof(HandlerMessagePipeline));
        Assert.Equal(ServiceLifetime.Scoped, handlerPipelineRegistration.Lifetime);

        using var provider = services.BuildServiceProvider(validateScopes: true);
        using var scope = provider.CreateScope();
        Assert.Same(
            scope.ServiceProvider.GetRequiredService<InboxMessagePipeline>(),
            scope.ServiceProvider.GetRequiredService<IInboundMessagePipeline>());
    }

    [Fact]
    public void UseInbox_CalledTwice_LeavesSinglePipelineRegistration()
    {
        var services = new ServiceCollection();
        var builder = services.AddAsyncomniaMessaging();

        builder.UseInbox();
        builder.UseInbox();

        Assert.Single(
            services,
            descriptor => descriptor.ServiceType == typeof(IInboundMessagePipeline));
        Assert.Single(
            services,
            descriptor => descriptor.ServiceType == typeof(HandlerMessagePipeline));
        var inboxPipeline = Assert.Single(
            services,
            descriptor => descriptor.ServiceType == typeof(InboxMessagePipeline));
        Assert.Equal(ServiceLifetime.Scoped, inboxPipeline.Lifetime);
        Assert.Equal(
            2,
            services.Count(descriptor => descriptor.ServiceType == typeof(IValidateOptions<InboxOptions>)));

        var hostedService = Assert.Single(
            services,
            descriptor => descriptor.ServiceType == typeof(IHostedService));
        Assert.Equal(typeof(RetentionBackgroundService), hostedService.ImplementationType);
        Assert.Equal(ServiceLifetime.Singleton, hostedService.Lifetime);
    }

    [Fact]
    public void UseInbox_WithoutConfiguration_ReturnsSameMessagingBuilder()
    {
        var services = new ServiceCollection();
        var builder = services.AddAsyncomniaMessaging();

        var returnedBuilder = builder.UseInbox();

        Assert.Same(builder, returnedBuilder);
    }
}
