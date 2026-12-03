using System.Data;
using System.Data.Common;
using System.Text.Json;
using System.Text.Json.Nodes;
using Asyncomnia.Messaging.Reliability.SqlServer.Configuration;
using Asyncomnia.Messaging.Reliability.SqlServer.Transactions;
using Asyncomnia.Messaging.Sagas.Persistence;
using Asyncomnia.Messaging.Sagas.Persistence.Definitions;
using Asyncomnia.Messaging.Sagas.StateMachine;
using Microsoft.Data.SqlClient;

namespace Asyncomnia.Messaging.Reliability.SqlServer.Sagas;

internal sealed class SqlServerSagaRepository<TSagaInstance>(ISagaDefinition<TSagaInstance> sagaDefinition, IDbTransactionAccessor dbTransactionAccessor)
    : ISagaRepository<TSagaInstance> where TSagaInstance : AsyncomniaSagaInstance
{
    private static readonly JsonSerializerOptions SerializerOptions = new(JsonSerializerDefaults.Web);
    private const string SagaIdentityIndexName = "UX_Saga_SagaName_CorrelationId";

    private readonly IDbTransactionAccessor _transactionAccessor = dbTransactionAccessor
        ?? throw new ArgumentNullException(nameof(dbTransactionAccessor));

    private readonly ISagaDefinition<TSagaInstance> _sagaDefinition = sagaDefinition
        ?? throw new ArgumentNullException(nameof(sagaDefinition));

    private const string SelectForUpdateSql = $@"
        SELECT [CurrentState], [DataJson], [DataVersion]
        FROM {SqlServerSagaDefaults.QualifiedTableName} WITH (UPDLOCK, ROWLOCK)
        WHERE [SagaName] = @SagaName AND [CorrelationId] = @CorrelationId";

    private const string InsertSql = $@"
        INSERT INTO {SqlServerSagaDefaults.QualifiedTableName}
        (
            [SagaName], [CorrelationId], [CurrentState], [DataJson], [DataVersion]
        )
        VALUES
        (
            @SagaName, @CorrelationId, @CurrentState, @DataJson, @DataVersion
        )";

    private const string UpdateSql = $@"
        UPDATE {SqlServerSagaDefaults.QualifiedTableName}
        SET [CurrentState] = @CurrentState,
            [DataJson] = @DataJson,
            [DataVersion] = @DataVersion,
            [UpdatedAt] = SYSUTCDATETIME()
        WHERE [SagaName] = @SagaName AND [CorrelationId] = @CorrelationId";

    public async Task<TSagaInstance?> GetForUpdateAsync(Guid correlationId, CancellationToken token)
    {
        if (correlationId == Guid.Empty)
        {
            throw new ArgumentException("Correlation ID cannot be empty", nameof(correlationId));
        }

        token.ThrowIfCancellationRequested();

        var (connection, transaction) = GetActiveTransaction();

        using var command = connection.CreateCommand();
        command.CommandText = SelectForUpdateSql;
        command.Transaction = transaction;

        AddParameter(command, "@SagaName", DbType.AnsiString, _sagaDefinition.SagaName, 128);
        AddParameter(command, "@CorrelationId", DbType.Guid, correlationId);

        if (command is not DbCommand dbCommand)
        {
            throw new InvalidOperationException("The database command must support asynchronous execution.");
        }

        await using var reader = await dbCommand.ExecuteReaderAsync(token);

        if (!await reader.ReadAsync(token))
        {
            return null;
        }

        var currentState = reader.GetString(0);
        var dataJson = reader.GetString(1);
        var dataVersion = reader.GetInt32(2);

        var node = JsonNode.Parse(dataJson);
        var data = node as JsonObject ?? throw new InvalidOperationException("Saga payload in database must be a JSON object.");
        var sagaInstanceSnapshot = new SagaInstanceSnapshot(currentState, data);

        var snapshot = _sagaDefinition.Upcast(sagaInstanceSnapshot, dataVersion);

        var instance = JsonSerializer.Deserialize<TSagaInstance>(snapshot.Data, SerializerOptions)
            ?? throw new InvalidOperationException($"Could not deserialize saga instance '{_sagaDefinition.SagaName}'.");

        // Db saved values are source of truth
        instance.CorrelationId = correlationId;
        instance.CurrentState = snapshot.CurrentState;

        return instance;
    }

    public async Task<bool> TryInsertAsync(TSagaInstance instance, CancellationToken token)
    {
        ValidateInstance(instance);
        token.ThrowIfCancellationRequested();

        var dataJson = JsonSerializer.Serialize(instance, SerializerOptions);
        var (connection, transaction) = GetActiveTransaction();

        using var command = connection.CreateCommand();
        command.CommandText = InsertSql;
        command.Transaction = transaction;

        AddParameter(command, "@SagaName", DbType.AnsiString, _sagaDefinition.SagaName, 128);
        AddParameter(command, "@CorrelationId", DbType.Guid, instance.CorrelationId);
        AddParameter(command, "@CurrentState", DbType.String, instance.CurrentState, 255);
        AddParameter(command, "@DataJson", DbType.String, dataJson, -1);
        AddParameter(command, "@DataVersion", DbType.Int32, _sagaDefinition.DataVersion);

        if (command is not DbCommand dbCommand)
        {
            throw new InvalidOperationException("The database command must support asynchronous execution.");
        }

        try
        {
            await dbCommand.ExecuteNonQueryAsync(token);
            return true;
        }
        catch (SqlException exception) when (IsSagaIdentityViolation(exception))
        {
            return false;
        }
    }

    public async Task UpdateAsync(TSagaInstance instance, CancellationToken token)
    {
        ValidateInstance(instance);
        token.ThrowIfCancellationRequested();

        var dataJson = JsonSerializer.Serialize(instance, SerializerOptions);
        var (connection, transaction) = GetActiveTransaction();

        using var command = connection.CreateCommand();
        command.CommandText = UpdateSql;
        command.Transaction = transaction;

        AddParameter(command, "@SagaName", DbType.AnsiString, _sagaDefinition.SagaName, 128);
        AddParameter(command, "@CorrelationId", DbType.Guid, instance.CorrelationId);
        AddParameter(command, "@CurrentState", DbType.String, instance.CurrentState, 255);
        AddParameter(command, "@DataJson", DbType.String, dataJson, -1);
        AddParameter(command, "@DataVersion", DbType.Int32, _sagaDefinition.DataVersion);

        if (command is not DbCommand dbCommand)
        {
            throw new InvalidOperationException("The database command must support asynchronous execution.");
        }

        var affectedRows = await dbCommand.ExecuteNonQueryAsync(token);
        if (affectedRows != 1)
        {
            throw new InvalidOperationException($"Saga instance '{_sagaDefinition.SagaName}' with correlation ID '{instance.CorrelationId}' does not exist.");
        }
    }

    private (IDbConnection Connection, IDbTransaction Transaction) GetActiveTransaction()
    {
        var transaction = _transactionAccessor.CurrentTransaction
            ?? throw new InvalidOperationException("An active saga transaction is required.");

        var connection = transaction.Connection
            ?? throw new InvalidOperationException("The current saga transaction is no longer associated with a database connection.");

        if (connection.State != ConnectionState.Open)
        {
            throw new InvalidOperationException("The database connection associated with the current saga transaction must be open.");
        }

        return (connection, transaction);
    }

    private static void AddParameter(IDbCommand command, string name, DbType type, object value, int? size = null)
    {
        var parameter = command.CreateParameter();
        parameter.ParameterName = name;
        parameter.DbType = type;
        parameter.Value = value;

        if (size.HasValue)
        {
            parameter.Size = size.Value;
        }

        command.Parameters.Add(parameter);
    }

    private static void ValidateInstance(TSagaInstance instance)
    {
        ArgumentNullException.ThrowIfNull(instance);

        if (instance.CorrelationId == Guid.Empty)
        {
            throw new ArgumentException("Saga instance correlation ID cannot be empty.", nameof(instance));
        }

        if (string.IsNullOrWhiteSpace(instance.CurrentState))
        {
            throw new ArgumentException("Saga instance current state cannot be empty.", nameof(instance));
        }
    }

    private static bool IsSagaIdentityViolation(SqlException exception)
    {
        return exception.Number is 2601 or 2627 &&
               exception.Message.Contains(SagaIdentityIndexName, StringComparison.OrdinalIgnoreCase);
    }
}
