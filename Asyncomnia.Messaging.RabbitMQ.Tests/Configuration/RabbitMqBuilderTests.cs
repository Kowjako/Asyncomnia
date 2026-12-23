using Asyncomnia.Messaging.RabbitMQ;
using Moq;
using RabbitMQ.Client;

namespace Asyncomnia.Messaging.RabbitMQ.Tests.Configuration;

public sealed class RabbitMqBuilderTests
{
    [Fact]
    public void Constructor_UsesQuorumQueuesByDefault()
    {
        var builder = new RabbitMqBuilder();

        Assert.Equal(RabbitMqQueueType.Quorum, builder.DefaultQueueType);
    }

    [Fact]
    public void CaptureUnroutableEvents_ConfiguresAndEnablesCapture()
    {
        var builder = new RabbitMqBuilder();
        builder.DisableUnroutableEventCapture();

        builder.CaptureUnroutableEvents(321, 654);

        Assert.True(builder.CaptureUnroutableEventsEnabled);
        Assert.Equal(321, builder.UnroutableQueueMaxLength);
        Assert.Equal(654, builder.UnroutableQueueMaxLengthBytes);
    }

    [Fact]
    public void DisableUnroutableEventCapture_DisablesCapture()
    {
        var builder = new RabbitMqBuilder();

        builder.DisableUnroutableEventCapture();

        Assert.False(builder.CaptureUnroutableEventsEnabled);
    }

    [Theory]
    [InlineData(0, 1)]
    [InlineData(-1, 1)]
    [InlineData(1, 0)]
    [InlineData(1, -1)]
    public void CaptureUnroutableEvents_WithInvalidLimit_Throws(
        int maxLength,
        long maxBytes)
    {
        var builder = new RabbitMqBuilder();

        Assert.Throws<ArgumentOutOfRangeException>(() =>
            builder.CaptureUnroutableEvents(maxLength, maxBytes));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    public void ConfigureConsumer_WithMissingEndpointName_Throws(
        string? endpointName)
    {
        var builder = new RabbitMqBuilder();

        Assert.ThrowsAny<ArgumentException>(() =>
            builder.ConfigureConsumer(endpointName!));
    }

    [Fact]
    public void ConfigureConsumer_WithoutConfiguration_UsesDefaults()
    {
        var builder = new RabbitMqBuilder();

        builder.ConfigureConsumer("billing-service");

        var options = new RabbitMqConsumerOptions();
        builder.ApplyConsumerTo(options);

        Assert.Equal("billing-service", options.EndpointName);
        Assert.Equal(RabbitMqQueueType.Quorum, options.DefaultQueueType);
        Assert.Equal((ushort)1, options.DefaultPrefetchCount);
        Assert.Equal((ushort)1, options.DefaultDispatcherConcurrency);
        Assert.False(options.DefaultSingleActiveConsumer);
        Assert.True(options.DeadLetteringEnabled);
        Assert.False(options.BrokerRetriesEnabled);
        Assert.Equal(
            [
                TimeSpan.FromSeconds(30),
                TimeSpan.FromMinutes(1),
                TimeSpan.FromMinutes(5)
            ],
            options.BrokerRetryDelays);
    }

    [Fact]
    public void ApplyTo_WithConfiguredQueueType_AppliesItToPublisherAndConsumerOptions()
    {
        var builder = new RabbitMqBuilder
        {
            DefaultQueueType = RabbitMqQueueType.Classic
        };
        builder.ConfigureConsumer("billing-service");
        var rabbitMqOptions = new RabbitMqOptions();
        var consumerOptions = new RabbitMqConsumerOptions();

        builder.ApplyTo(rabbitMqOptions);
        builder.ApplyConsumerTo(consumerOptions);

        Assert.Equal(RabbitMqQueueType.Classic, rabbitMqOptions.DefaultQueueType);
        Assert.Equal(RabbitMqQueueType.Classic, consumerOptions.DefaultQueueType);
    }

    [Fact]
    public void ConfigureConsumer_WhenAlreadyConfigured_Throws()
    {
        var builder = new RabbitMqBuilder();
        builder.ConfigureConsumer("billing-service");

        var exception = Assert.Throws<InvalidOperationException>(() =>
            builder.ConfigureConsumer("other-service", _ => { }));

        Assert.Contains("already been configured", exception.Message);
    }

    [Fact]
    public void ApplyTo_WithoutConnectionName_UsesConsumerEndpointName()
    {
        var builder = new RabbitMqBuilder();
        builder.ConfigureConsumer("billing-service");
        var options = new RabbitMqOptions();

        builder.ApplyTo(options);

        Assert.Equal("billing-service", options.ConnectionName);
    }

    [Fact]
    public void ApplyTo_WithConnectionName_UsesItInsteadOfConsumerEndpointName()
    {
        var builder = new RabbitMqBuilder { ConnectionName = "billing-api" };
        builder.ConfigureConsumer("billing-service");
        var options = new RabbitMqOptions();

        builder.ApplyTo(options);

        Assert.Equal("billing-api", options.ConnectionName);
    }

    [Fact]
    public void ApplyTo_WithoutConnectionNameAndConsumer_LeavesConnectionNameEmpty()
    {
        var builder = new RabbitMqBuilder();
        var options = new RabbitMqOptions();

        builder.ApplyTo(options);

        Assert.Null(options.ConnectionName);
    }

    [Fact]
    public void ApplyTo_CopiesConnectionSettings()
    {
        var credentialsProvider = new Mock<ICredentialsProvider>().Object;
        string[] clusterHosts = ["rabbit-1.example.com", "rabbit-2.example.com"];
        var builder = new RabbitMqBuilder
        {
            CredentialsProvider = credentialsProvider,
            Heartbeat = TimeSpan.FromSeconds(20),
            ClusterHosts = clusterHosts
        };
        var options = new RabbitMqOptions();

        builder.ApplyTo(options);

        Assert.Same(credentialsProvider, options.CredentialsProvider);
        Assert.Equal(TimeSpan.FromSeconds(20), options.Heartbeat);
        Assert.Equal(clusterHosts, options.ClusterHosts);
        Assert.Null(options.ConfigureTls);
    }

    [Fact]
    public void ConfigureTls_WhenCalledMultipleTimes_AppliesConfigurationsInCallOrder()
    {
        var builder = new RabbitMqBuilder();
        builder.ConfigureTls(tls => tls.Ssl.ServerName = "first.example.com");
        builder.ConfigureTls(tls => tls.Ssl.ServerName = "second.example.com");
        var options = new RabbitMqOptions();
        var ssl = new SslOption();

        builder.ApplyTo(options);
        options.ConfigureTls!(new RabbitMqTlsBuilder(ssl));

        Assert.Equal("second.example.com", ssl.ServerName);
    }

    [Fact]
    public void ConfigureTls_WithNullConfiguration_Throws()
    {
        var builder = new RabbitMqBuilder();

        Assert.Throws<ArgumentNullException>(() => builder.ConfigureTls(null!));
    }
}
