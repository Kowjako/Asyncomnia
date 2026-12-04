namespace Asyncomnia.Messaging.Retention;

internal interface IRetentionOptions
{
    string Name { get; }
    bool CleanupEnabled { get; }
    int CleanupBatchSize { get; }
    TimeSpan CleanupInterval { get; }
}