using System.Data;

namespace Asyncomnia.Messaging.SqlServer.Transactions;

internal sealed class StandaloneDbTransactionAccessor : IDbTransactionAccessor
{
    public IDbTransaction? CurrentTransaction => null;
}