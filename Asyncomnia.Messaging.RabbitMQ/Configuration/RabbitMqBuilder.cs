using RabbitMQ.Client;

namespace Asyncomnia.Messaging.RabbitMQ;

public sealed class RabbitMqBuilder
{
    private RabbitMqConsumerBuilder? _consumer;
    private Action<RabbitMqTlsBuilder>? _configureTls;

    internal RabbitMqBuilder() { }

    public string ConnectionString { get; set; } = string.Empty;

    public int PublisherChannelCount { get; set; } = 4;

    public bool CaptureUnroutableEventsEnabled { get; private set; } = true;

    public int UnroutableQueueMaxLength { get; private set; } = 10_000;

    public long UnroutableQueueMaxLengthBytes { get; private set; } = 256L * 1024 * 1024;

    internal bool ConsumerConfigured => _consumer is not null;

    public RabbitMqQueueType DefaultQueueType { get; set; } = RabbitMqQueueType.Quorum;

    /// <summary>
    /// Connection name visible in RabbitMQ management UI; defaults to the consumer endpoint name
    /// </summary>
    public string? ConnectionName { get; set; }

    /// <summary>
    /// Alternative to user name and password in ConnectionString (e.g. secrets vault, OAuth2)
    /// </summary>
    public ICredentialsProvider? CredentialsProvider { get; set; }

    /// <summary>
    /// AMQP heartbeat; lower it when a load balancer closes idle connections sooner than the default 60 s
    /// </summary>
    public TimeSpan? Heartbeat { get; set; }

    /// <summary>
    /// Cluster nodes when there is no load balancer; port, virtual host, credentials and TLS come from ConnectionString
    /// </summary>
    public IReadOnlyList<string> ClusterHosts { get; set; } = [];

    /// <summary>
    /// Can be called multiple times, configurations are applied in call order
    /// </summary>
    public void ConfigureTls(Action<RabbitMqTlsBuilder> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        _configureTls += configure;
    }

    public void CaptureUnroutableEvents(int maxLength, long maxBytes)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxLength, 1);
        ArgumentOutOfRangeException.ThrowIfLessThan(maxBytes, 1);

        CaptureUnroutableEventsEnabled = true;
        UnroutableQueueMaxLength = maxLength;
        UnroutableQueueMaxLengthBytes = maxBytes;
    }

    public void DisableUnroutableEventCapture()
    {
        CaptureUnroutableEventsEnabled = false;
    }

    public void ConfigureConsumer(string endpointName, Action<RabbitMqConsumerBuilder>? configure = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);

        if (_consumer is not null)
        {
            throw new InvalidOperationException("RabbitMQ consumer has already been configured.");
        }

        var consumer = new RabbitMqConsumerBuilder(endpointName);

        configure?.Invoke(consumer);

        _consumer = consumer;
    }

    internal void ApplyTo(RabbitMqOptions options)
    {
        options.ConnectionString = ConnectionString;
        options.PublisherChannelCount = PublisherChannelCount;
        options.CaptureUnroutableEvents = CaptureUnroutableEventsEnabled;
        options.UnroutableQueueMaxLength = UnroutableQueueMaxLength;
        options.UnroutableQueueMaxLengthBytes = UnroutableQueueMaxLengthBytes;
        options.DefaultQueueType = DefaultQueueType;

        // If we will not set connection name, and service doesn't have consumer, then here it will be null
        // RabbitMQ.Client has it null by default
        options.ConnectionName = ConnectionName ?? _consumer?.EndpointName;
        options.CredentialsProvider = CredentialsProvider;
        options.Heartbeat = Heartbeat;
        options.ClusterHosts = ClusterHosts.ToArray();
        options.ConfigureTls = _configureTls;
    }

    internal void ApplyConsumerTo(RabbitMqConsumerOptions options)
    {
        if (_consumer is null)
        {
            throw new InvalidOperationException("RabbitMQ consumer is not configured.");
        }

        options.DefaultQueueType = DefaultQueueType;

        _consumer.ApplyTo(options);
    }
}
