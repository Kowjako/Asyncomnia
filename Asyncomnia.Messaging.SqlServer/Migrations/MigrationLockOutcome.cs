namespace Asyncomnia.Messaging.SqlServer.Migrations;

internal enum MigrationLockOutcome
{
    Acquired,
    Retry,
    Canceled,
    Failed
}
