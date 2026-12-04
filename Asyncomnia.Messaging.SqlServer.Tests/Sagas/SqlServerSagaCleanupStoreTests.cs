using Asyncomnia.Messaging.SqlServer.Sagas.Retention;
using Asyncomnia.Messaging.SqlServer.Tests.TestDoubles;

namespace Asyncomnia.Messaging.SqlServer.Tests.Sagas;

public sealed class SqlServerSagaCleanupStoreTests
{
    [Fact]
    public void Constructor_WhenConnectionFactoryIsNull_ThrowsArgumentNullException()
    {
        Assert.Throws<ArgumentNullException>(() =>
            new SqlServerSagaCleanupStore(null!));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public async Task DeleteFinalizedAsync_WhenRetentionIsNotPositive_ThrowsArgumentOutOfRangeException(
        int retentionSeconds)
    {
        var store = CreateStore();

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            store.DeleteFinalizedAsync(
                TimeSpan.FromSeconds(retentionSeconds),
                batchSize: 10));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public async Task DeleteFinalizedAsync_WhenBatchSizeIsNotPositive_ThrowsArgumentOutOfRangeException(
        int batchSize)
    {
        var store = CreateStore();

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            store.DeleteFinalizedAsync(
                TimeSpan.FromDays(1),
                batchSize));
    }

    private static SqlServerSagaCleanupStore CreateStore()
    {
        return new SqlServerSagaCleanupStore(new TestSqlServerConnectionFactory());
    }
}
