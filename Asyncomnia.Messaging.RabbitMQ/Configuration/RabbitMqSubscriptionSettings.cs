namespace Asyncomnia.Messaging.RabbitMQ;

internal sealed record RabbitMqSubscriptionSettings(
    RabbitMqQueueType QueueType,
    bool SingleActiveConsumer,
    ushort PrefetchCount,
    ushort DispatcherConcurrency);
