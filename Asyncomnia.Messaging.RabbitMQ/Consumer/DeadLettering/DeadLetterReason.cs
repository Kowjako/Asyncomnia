namespace Asyncomnia.Messaging.RabbitMQ.Consumer.DeadLettering;

internal static class DeadLetterReason
{
    public const string MissingContractType = "missing-contract-type";
    public const string UnknownContract = "unknown-contract";
    public const string NotConfiguredForSubscription = "not-configured-for-subscription";
    public const string InvalidMessage = "invalid-message";
    public const string ProcessingFailed = "processing-failed";
}