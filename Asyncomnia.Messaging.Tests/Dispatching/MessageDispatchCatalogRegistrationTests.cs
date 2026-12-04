using Asyncomnia.Messaging.DependencyInjection;
using Asyncomnia.Messaging.Dispatching;
using Asyncomnia.Messaging.Tests.TestDoubles;
using Microsoft.Extensions.DependencyInjection;

namespace Asyncomnia.Messaging.Tests.Dispatching;

public sealed class MessageDispatchCatalogRegistrationTests
{
    [Fact]
    public void AddAsyncomniaMessaging_WithoutHandlers_RegistersEmptyCatalog()
    {
        var services = new ServiceCollection();
        services.AddAsyncomniaMessaging();
        using var provider = services.BuildServiceProvider();

        var catalog = provider.GetRequiredService<IMessageDispatchCatalog>();

        Assert.Empty(catalog.MessageTypes);
    }

    [Fact]
    public void RegisterHandlers_AddsEventAndCommandTypesToCatalog()
    {
        var services = new ServiceCollection();
        services
            .AddAsyncomniaMessaging()
            .RegisterEventHandler<TestEvent, FirstEventHandler>()
            .RegisterCommandHandler<TestCommand, FirstCommandHandler>();
        using var provider = services.BuildServiceProvider();

        var catalog = provider.GetRequiredService<IMessageDispatchCatalog>();

        Assert.Equal([typeof(TestEvent), typeof(TestCommand)], catalog.MessageTypes);
    }

    [Fact]
    public void RegisterEventHandler_WithMultipleHandlers_AddsEventTypeOnce()
    {
        var services = new ServiceCollection();
        services
            .AddAsyncomniaMessaging()
            .RegisterEventHandler<TestEvent, FirstEventHandler>()
            .RegisterEventHandler<TestEvent, SecondEventHandler>();
        using var provider = services.BuildServiceProvider();

        var catalog = provider.GetRequiredService<IMessageDispatchCatalog>();

        Assert.Equal([typeof(TestEvent)], catalog.MessageTypes);
    }

    [Fact]
    public void RegisterHandlersFromAssemblyContaining_AddsAllHandledMessageTypesToCatalog()
    {
        var services = new ServiceCollection();
        services
            .AddAsyncomniaMessaging()
            .RegisterHandlersFromAssemblyContaining<MessageDispatchCatalogRegistrationTests>();
        using var provider = services.BuildServiceProvider();

        var catalog = provider.GetRequiredService<IMessageDispatchCatalog>();

        Type[] expectedMessageTypes =
        [
            typeof(ScannedEvent),
            typeof(FirstMultiScannedEvent),
            typeof(SecondMultiScannedEvent),
            typeof(ScannedCommand)
        ];

        Assert.Equal(
            expectedMessageTypes.OrderBy(x => x.FullName),
            catalog.MessageTypes.OrderBy(x => x.FullName));
    }

    [Fact]
    public void RegisterHandlersFromAssemblyContaining_WhenCalledTwice_DoesNotDuplicateMessageTypes()
    {
        var services = new ServiceCollection();
        var builder = services.AddAsyncomniaMessaging();
        builder.RegisterHandlersFromAssemblyContaining<MessageDispatchCatalogRegistrationTests>();
        builder.RegisterHandlersFromAssemblyContaining<MessageDispatchCatalogRegistrationTests>();
        using var provider = services.BuildServiceProvider();

        var catalog = provider.GetRequiredService<IMessageDispatchCatalog>();

        Assert.Equal(4, catalog.MessageTypes.Count);
        Assert.Equal(4, catalog.MessageTypes.Distinct().Count());
    }
}
