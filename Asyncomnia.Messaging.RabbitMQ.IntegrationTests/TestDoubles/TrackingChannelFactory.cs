using System.Collections.Concurrent;
using Asyncomnia.Messaging.RabbitMQ.Infrastructure.Amqp.Channels;
using RabbitMQ.Client;

namespace Asyncomnia.Messaging.RabbitMQ.IntegrationTests.TestDoubles;

// Wraps the real channel factory and remembers every created channel,
// so tests can count channels or break a specific one (publisher pool slot, consumer).
internal sealed class TrackingChannelFactory(IRabbitMqChannelFactory inner) : IRabbitMqChannelFactory
{
    private readonly ConcurrentQueue<(IChannel Channel, CreateChannelOptions? Options)> _channels = new();

    // Publisher pool slots are the only channels created with publisher confirms
    public IReadOnlyList<IChannel> PublisherChannels => _channels
        .Where(created => created.Options?.PublisherConfirmationsEnabled == true)
        .Select(created => created.Channel)
        .ToArray();

    // Consumers are the only channels created with consumer dispatch concurrency
    public IReadOnlyList<IChannel> ConsumerChannels => _channels
        .Where(created => created.Options?.ConsumerDispatchConcurrency is not null)
        .Select(created => created.Channel)
        .ToArray();

    public async Task<IChannel> CreateAsync(CreateChannelOptions? options = null, CancellationToken token = default)
    {
        var channel = await inner.CreateAsync(options, token);
        _channels.Enqueue((channel, options));
        return channel;
    }
}
