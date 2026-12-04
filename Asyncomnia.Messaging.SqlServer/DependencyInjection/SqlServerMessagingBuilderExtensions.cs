using Asyncomnia.Messaging.DelayedPublishing;
using Asyncomnia.Messaging.Inbox;
using Asyncomnia.Messaging.Outbox;
using Asyncomnia.Messaging.SqlServer;
using Asyncomnia.Messaging.SqlServer.DelayedPublishing;
using Asyncomnia.Messaging.SqlServer.Inbox;
using Asyncomnia.Messaging.SqlServer.Migrations;
using Asyncomnia.Messaging.SqlServer.Outbox;
using Asyncomnia.Messaging.SqlServer.Outbox.Retention;
using Asyncomnia.Messaging.SqlServer.Sagas;
using Asyncomnia.Messaging.SqlServer.Sagas.Retention;
using Asyncomnia.Messaging.SqlServer.Transactions;
using Asyncomnia.Messaging.Sagas.Persistence;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Asyncomnia.Messaging.DependencyInjection;

public static class SqlServerMessagingBuilderExtensions
{
    public static AsyncomniaMessagingBuilder UseSqlServer(this AsyncomniaMessagingBuilder builder, Action<SqlServerBuilder> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configure);

        var sqlServer = new SqlServerBuilder(builder.Services);

        // Configure adapters first so their registrations take precedence over defaults.
        configure(sqlServer);

        sqlServer.EnsureConnectionSourceConfigured();

        builder.Services.TryAddScoped<SqlServerMigrator>();

        builder.Services.TryAddScoped<IOutboxStore, SqlServerOutboxStore>();
        builder.Services.TryAddScoped<IOutboxWriter, SqlServerOutboxWriter>();
        builder.Services.TryAddScoped<IInboxWriter, SqlServerInboxWriter>();

        builder.Services.TryAddScoped<IDbTransactionAccessor, StandaloneDbTransactionAccessor>();

        builder.Services.TryAddScoped<IInboxCleanupStore, SqlServerInboxCleanupStore>();
        builder.Services.TryAddScoped<IDelayedMessageWriter, SqlServerDelayedMessageWriter>();
        builder.Services.TryAddScoped<IDelayedMessageStore, SqlServerDelayedMessageStore>();

        builder.Services.TryAddScoped(typeof(ISagaRepository<>), typeof(SqlServerSagaRepository<>));
        builder.Services.TryAddScoped<ISagaCleanupStore, SqlServerSagaCleanupStore>();

        builder.Services.TryAddScoped<IOutboxCleanupStore, SqlServerOutboxCleanupStore>();

        return builder;
    }
}
