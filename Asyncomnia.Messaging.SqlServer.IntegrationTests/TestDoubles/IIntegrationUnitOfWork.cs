using Asyncomnia.Messaging.Inbox;
using Asyncomnia.Messaging.SqlServer.Transactions;

namespace Asyncomnia.Messaging.SqlServer.IntegrationTests.TestDoubles;

internal interface IIntegrationUnitOfWork : IInboundTransaction, IDbTransactionAccessor
{
    Task InsertOrderAsync(Guid id, string description, CancellationToken token = default);
}
