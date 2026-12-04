using Microsoft.Data.SqlClient;

namespace Asyncomnia.Messaging.SqlServer.Infrastructure.Connection;

internal interface ISqlServerConnectionFactory
{
    ValueTask<SqlConnection> OpenConnectionAsync(CancellationToken token = default);
}