using Asyncomnia.Messaging.DelayedPublishing;
using Asyncomnia.Messaging.Inbox;
using Asyncomnia.Messaging.Outbox;
using Asyncomnia.Messaging.SqlServer;
using Asyncomnia.Messaging.SqlServer.DelayedPublishing;
using Asyncomnia.Messaging.SqlServer.Outbox;
using Asyncomnia.Messaging.SqlServer.Transactions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Asyncomnia.Messaging.DependencyInjection;

public static class AdoNetMessagingBuilderExtensions
{
    public static SqlServerBuilder UseAdoNet<TTransaction>(this SqlServerBuilder builder)
        where TTransaction : class, IInboundTransaction, IDbTransactionAccessor
    {
        ArgumentNullException.ThrowIfNull(builder);

        builder.Services.RemoveAll<IOutboxWriter>();
        builder.Services.AddScoped<IOutboxWriter, SqlServerOutboxWriter>();

        builder.Services.RemoveAll<IDelayedMessageWriter>();
        builder.Services.AddScoped<IDelayedMessageWriter, SqlServerDelayedMessageWriter>();

        return builder.UseInboundTransaction<TTransaction>();
    }
}