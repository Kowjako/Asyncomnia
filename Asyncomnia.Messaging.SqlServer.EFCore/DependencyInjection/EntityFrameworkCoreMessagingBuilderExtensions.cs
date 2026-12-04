using Asyncomnia.Messaging.DelayedPublishing;
using Asyncomnia.Messaging.Outbox;
using Asyncomnia.Messaging.SqlServer;
using Asyncomnia.Messaging.SqlServer.EFCore.DelayedPublishing;
using Asyncomnia.Messaging.SqlServer.EFCore.Inbox;
using Asyncomnia.Messaging.SqlServer.EFCore.Infrastructure;
using Asyncomnia.Messaging.SqlServer.EFCore.Outbox;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Asyncomnia.Messaging.DependencyInjection;

public static class EntityFrameworkCoreMessagingBuilderExtensions
{
    public static SqlServerBuilder UseEntityFrameworkCore<TDbContext>(this SqlServerBuilder builder)
        where TDbContext : DbContext
    {
        ArgumentNullException.ThrowIfNull(builder);

        builder.TryUseConnectionFactory<EntityFrameworkCoreSqlServerConnectionFactory<TDbContext>>();

        builder.Services.RemoveAll<IOutboxWriter>();
        builder.Services.AddScoped<IOutboxWriter, EntityFrameworkCoreOutboxWriter<TDbContext>>();

        builder.Services.RemoveAll<IDelayedMessageWriter>();
        builder.Services.AddScoped<IDelayedMessageWriter, EntityFrameworkCoreDelayedMessageWriter<TDbContext>>();

        return builder.UseInboundTransaction<EntityFrameworkCoreInboundTransaction<TDbContext>>();
    }
}