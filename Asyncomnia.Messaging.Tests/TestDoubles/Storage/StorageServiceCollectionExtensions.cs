using Asyncomnia.Messaging.DelayedPublishing;
using Asyncomnia.Messaging.Inbox;
using Asyncomnia.Messaging.Outbox;
using Asyncomnia.Messaging.Sagas;
using Asyncomnia.Messaging.Sagas.Persistence;
using Asyncomnia.Messaging.Transport;
using Microsoft.Extensions.DependencyInjection;
using Moq;

namespace Asyncomnia.Messaging.Tests.TestDoubles.Storage;

// Registers storage and transport stand-ins, so startup validation of a feature passes in DI tests
internal static class StorageServiceCollectionExtensions
{
    public static IServiceCollection AddInboxStorageMocks(this IServiceCollection services)
    {
        services.AddSingleton(Mock.Of<IInboxWriter>());
        services.AddSingleton(Mock.Of<IInboundTransaction>());
        services.AddSingleton(Mock.Of<IInboxCleanupStore>());

        return services;
    }

    public static IServiceCollection AddOutboxStorageMocks(this IServiceCollection services)
    {
        services.AddSingleton(Mock.Of<IOutboxStore>());
        services.AddSingleton(Mock.Of<IOutboxCleanupStore>());
        services.AddSingleton(Mock.Of<IOutboundTransport>());

        return services;
    }

    public static IServiceCollection AddDelayedStorageMocks(this IServiceCollection services)
    {
        services.AddSingleton(Mock.Of<IDelayedMessageWriter>());
        services.AddSingleton(Mock.Of<IDelayedMessageStore>());

        return services;
    }

    public static IServiceCollection AddSagaStorageMocks<TSagaInstance>(this IServiceCollection services)
        where TSagaInstance : AsyncomniaSagaInstance
    {
        services.AddScoped(_ => Mock.Of<ISagaRepository<TSagaInstance>>());
        services.AddSingleton(Mock.Of<ISagaCleanupStore>());

        return services;
    }
}
