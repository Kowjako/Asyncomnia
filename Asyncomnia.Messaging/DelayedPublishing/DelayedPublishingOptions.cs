namespace Asyncomnia.Messaging.DelayedPublishing;

public sealed class DelayedPublishingOptions
{
    public int BatchSize { get; set; } = 100;

    public TimeSpan PollingInterval { get; set; } = TimeSpan.FromSeconds(1);
}