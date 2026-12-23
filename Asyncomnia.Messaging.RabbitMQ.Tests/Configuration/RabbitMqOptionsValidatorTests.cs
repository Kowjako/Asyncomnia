using Asyncomnia.Messaging.RabbitMQ;
using Moq;
using RabbitMQ.Client;

namespace Asyncomnia.Messaging.RabbitMQ.Tests.Configuration;

public sealed class RabbitMqOptionsValidatorTests
{
    private readonly RabbitMqOptionsValidator _validator = new();

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    public void Validate_WhenConnectionStringIsMissing_ReturnsFailure(string? connectionString)
    {
        var options = new RabbitMqOptions
        {
            ConnectionString = connectionString!
        };

        var result = _validator.Validate(null, options);

        Assert.True(result.Failed);
        Assert.Contains(nameof(RabbitMqOptions.ConnectionString), result.FailureMessage);
    }

    [Theory]
    [InlineData("host=localhost")]
    [InlineData("localhost")]
    [InlineData("http://localhost")]
    public void Validate_WhenConnectionStringIsNotAnAmqpUri_ReturnsFailure(
        string connectionString)
    {
        var options = new RabbitMqOptions
        {
            ConnectionString = connectionString
        };

        var result = _validator.Validate(null, options);

        Assert.True(result.Failed);
        Assert.Contains(nameof(RabbitMqOptions.ConnectionString), result.FailureMessage);
    }

    [Theory]
    [InlineData("amqp://guest:guest@localhost:5672/")]
    [InlineData("amqps://rabbitmq.example.com/")]
    public void Validate_WhenConnectionStringIsAnAmqpUri_ReturnsSuccess(
        string connectionString)
    {
        var options = new RabbitMqOptions
        {
            ConnectionString = connectionString
        };

        var result = _validator.Validate(null, options);

        Assert.True(result.Succeeded);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void Validate_WhenPublisherChannelCountIsNotPositive_ReturnsFailure(
        int publisherChannelCount)
    {
        var options = new RabbitMqOptions
        {
            ConnectionString =
                "amqp://guest:guest@localhost:5672/",
            PublisherChannelCount = publisherChannelCount
        };

        var result = _validator.Validate(null, options);

        Assert.True(result.Failed);
        Assert.Contains(
            nameof(RabbitMqOptions.PublisherChannelCount),
            result.FailureMessage);
    }

    [Fact]
    public void Validate_WhenDefaultQueueTypeIsInvalid_ReturnsFailure()
    {
        var options = CreateValidOptions();
        options.DefaultQueueType = (RabbitMqQueueType)int.MaxValue;

        var result = _validator.Validate(null, options);

        Assert.True(result.Failed);
        Assert.Contains(
            nameof(RabbitMqOptions.DefaultQueueType),
            result.FailureMessage);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void Validate_WhenUnroutableQueueMaxLengthIsNotPositive_ReturnsFailure(
        int maxLength)
    {
        var options = CreateValidOptions();
        options.UnroutableQueueMaxLength = maxLength;

        var result = _validator.Validate(null, options);

        Assert.True(result.Failed);
        Assert.Contains(
            nameof(RabbitMqOptions.UnroutableQueueMaxLength),
            result.FailureMessage);
    }

    [Theory]
    [InlineData(0L)]
    [InlineData(-1L)]
    public void Validate_WhenUnroutableQueueMaxLengthBytesIsNotPositive_ReturnsFailure(
        long maxLengthBytes)
    {
        var options = CreateValidOptions();
        options.UnroutableQueueMaxLengthBytes = maxLengthBytes;

        var result = _validator.Validate(null, options);

        Assert.True(result.Failed);
        Assert.Contains(
            nameof(RabbitMqOptions.UnroutableQueueMaxLengthBytes),
            result.FailureMessage);
    }

    [Fact]
    public void Validate_WhenHeartbeatIsNegative_ReturnsFailure()
    {
        var options = CreateValidOptions();
        options.Heartbeat = TimeSpan.FromSeconds(-1);

        var result = _validator.Validate(null, options);

        Assert.True(result.Failed);
        Assert.Contains(nameof(RabbitMqOptions.Heartbeat), result.FailureMessage);
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData("rabbit 1")]
    [InlineData("rabbit-1.example.com:5672")]
    public void Validate_WhenClusterHostIsInvalid_ReturnsFailure(string host)
    {
        var options = CreateValidOptions();
        options.ClusterHosts = ["rabbit-1.example.com", host];

        var result = _validator.Validate(null, options);

        Assert.True(result.Failed);
        Assert.Contains(nameof(RabbitMqOptions.ClusterHosts), result.FailureMessage);
    }

    [Fact]
    public void Validate_WithValidClusterHosts_ReturnsSuccess()
    {
        var options = CreateValidOptions();
        options.ClusterHosts = ["rabbit-1.example.com", "rabbit-2", "10.0.0.5"];

        var result = _validator.Validate(null, options);

        Assert.True(result.Succeeded);
    }

    [Fact]
    public void Validate_WhenConnectionFactoryConfigurationIsInvalid_ReturnsBuilderMessage()
    {
        var options = CreateValidOptions();
        options.CredentialsProvider = new Mock<ICredentialsProvider>().Object;

        var result = _validator.Validate(null, options);

        Assert.True(result.Failed);
        Assert.Contains(nameof(RabbitMqOptions.CredentialsProvider), result.FailureMessage);
    }

    [Fact]
    public void Validate_WithCertificateAuthenticationWithoutClientCertificate_ReturnsFailure()
    {
        var options = new RabbitMqOptions
        {
            ConnectionString = "amqps://rabbit.example.com/",
            ConfigureTls = tls => tls.UseCertificateAuthentication()
        };

        var result = _validator.Validate(null, options);

        Assert.True(result.Failed);
        Assert.Contains("client certificate", result.FailureMessage);
    }

    private static RabbitMqOptions CreateValidOptions()
    {
        return new RabbitMqOptions
        {
            ConnectionString = "amqp://guest:guest@localhost:5672/"
        };
    }
}
