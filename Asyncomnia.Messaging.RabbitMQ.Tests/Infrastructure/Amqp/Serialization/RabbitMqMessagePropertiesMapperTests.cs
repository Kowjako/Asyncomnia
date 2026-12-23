using System.Text;
using Asyncomnia.Messaging.RabbitMQ.Infrastructure.Amqp.Serialization;
using RabbitMQ.Client;

namespace Asyncomnia.Messaging.RabbitMQ.Tests.Infrastructure.Amqp.Serialization;

public sealed class RabbitMqMessagePropertiesMapperTests
{
    [Fact]
    public void MapToBrokerProperties_WithContractTypeAndMetadata_ReturnsPersistentJsonProperties()
    {
        var messageId = Guid.NewGuid();
        var correlationId = Guid.NewGuid();
        var createdAt = new DateTimeOffset(2026, 11, 7, 12, 30, 45, TimeSpan.Zero);
        var metadata = new MessageMetadata(messageId, createdAt)
        {
            CorrelationId = correlationId
        };

        var properties = RabbitMqMessagePropertiesMapper.MapToBrokerProperties(
            "events/clients/client-created",
            metadata);

        Assert.Equal(RabbitMqMessagePropertiesMapper.JsonContentType, properties.ContentType);
        Assert.Equal(RabbitMqMessagePropertiesMapper.Utf8ContentEncoding, properties.ContentEncoding);
        Assert.Equal("events/clients/client-created", properties.Type);
        Assert.Equal(messageId.ToString("D"), properties.MessageId);
        Assert.Equal(correlationId.ToString("D"), properties.CorrelationId);
        Assert.Equal(createdAt.ToUnixTimeSeconds(), properties.Timestamp.UnixTime);
        Assert.Equal(DeliveryModes.Persistent, properties.DeliveryMode);
    }

    [Fact]
    public void MapToBrokerProperties_WithoutCorrelationId_LeavesCorrelationIdEmpty()
    {
        var metadata = new MessageMetadata(Guid.NewGuid(), DateTimeOffset.UtcNow);

        var properties = RabbitMqMessagePropertiesMapper.MapToBrokerProperties(
            "events/clients/client-created",
            metadata);

        Assert.Null(properties.CorrelationId);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData(" ")]
    public void MapToBrokerProperties_WhenContractTypeIsEmpty_Throws(string? contractType)
    {
        var metadata = new MessageMetadata(Guid.NewGuid(), DateTimeOffset.UtcNow);

        Assert.ThrowsAny<ArgumentException>(
            () => RabbitMqMessagePropertiesMapper.MapToBrokerProperties(contractType!, metadata));
    }

    [Fact]
    public void MapToBrokerProperties_WhenMetadataIsNull_Throws()
    {
        Assert.Throws<ArgumentNullException>(
            () => RabbitMqMessagePropertiesMapper.MapToBrokerProperties(
                "events/clients/client-created",
                null!));
    }

    [Fact]
    public void MapToAsyncomniaProperties_WithValidProperties_ReturnsMessageMetadata()
    {
        var messageId = Guid.NewGuid();
        var correlationId = Guid.NewGuid();
        var createdAt = new DateTimeOffset(2026, 11, 7, 12, 30, 45, TimeSpan.Zero);
        var properties = new BasicProperties
        {
            MessageId = messageId.ToString("D"),
            CorrelationId = correlationId.ToString("D"),
            Timestamp = new AmqpTimestamp(createdAt.ToUnixTimeSeconds())
        };

        var metadata = RabbitMqMessagePropertiesMapper.MapToAsyncomniaProperties(properties);

        Assert.Equal(messageId, metadata.MessageId);
        Assert.Equal(correlationId, metadata.CorrelationId);
        Assert.Equal(createdAt, metadata.CreatedAt);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("invalid-message-id")]
    [InlineData("00000000-0000-0000-0000-000000000000")]
    public void MapToAsyncomniaProperties_WithInvalidMessageId_Throws(string? messageId)
    {
        var properties = CreateValidProperties();
        properties.MessageId = messageId!;

        var exception = Assert.Throws<InvalidOperationException>(
            () => RabbitMqMessagePropertiesMapper.MapToAsyncomniaProperties(properties));

        Assert.Contains(nameof(BasicProperties.MessageId), exception.Message);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    public void MapToAsyncomniaProperties_WithoutCorrelationId_ReturnsMetadataWithoutCorrelationId(string? correlationId)
    {
        var properties = CreateValidProperties();
        properties.CorrelationId = correlationId!;

        var metadata = RabbitMqMessagePropertiesMapper.MapToAsyncomniaProperties(properties);

        Assert.Null(metadata.CorrelationId);
    }

    [Theory]
    [InlineData("invalid-correlation-id")]
    [InlineData("00000000-0000-0000-0000-000000000000")]
    public void MapToAsyncomniaProperties_WithInvalidCorrelationId_Throws(string correlationId)
    {
        var properties = CreateValidProperties();
        properties.CorrelationId = correlationId;

        var exception = Assert.Throws<InvalidOperationException>(
            () => RabbitMqMessagePropertiesMapper.MapToAsyncomniaProperties(properties));

        Assert.Contains(nameof(BasicProperties.CorrelationId), exception.Message);
    }

    [Theory]
    [InlineData(long.MinValue)]
    [InlineData(long.MaxValue)]
    public void MapToAsyncomniaProperties_WithTimestampOutsideDateTimeOffsetRange_Throws(long timestamp)
    {
        var properties = CreateValidProperties();
        properties.Timestamp = new AmqpTimestamp(timestamp);

        var exception = Assert.Throws<InvalidOperationException>(
            () => RabbitMqMessagePropertiesMapper.MapToAsyncomniaProperties(properties));

        Assert.Contains(nameof(BasicProperties.Timestamp), exception.Message);
        Assert.IsType<ArgumentOutOfRangeException>(exception.InnerException);
    }

    [Fact]
    public void MapToAsyncomniaProperties_WhenPropertiesAreNull_Throws()
    {
        Assert.Throws<ArgumentNullException>(
            () => RabbitMqMessagePropertiesMapper.MapToAsyncomniaProperties(null!));
    }

    [Fact]
    public void MapToBrokerProperties_WithHeaders_WritesHeadersAsStrings()
    {
        var metadata = new MessageMetadata(Guid.NewGuid(), DateTimeOffset.UtcNow)
        {
            Headers = new Dictionary<string, string>
            {
                ["tenant-id"] = "acme",
                ["empty-value"] = string.Empty
            }
        };

        var properties = RabbitMqMessagePropertiesMapper.MapToBrokerProperties(
            "events/clients/client-created",
            metadata);

        Assert.NotNull(properties.Headers);
        Assert.Equal(2, properties.Headers!.Count);
        Assert.Equal("acme", properties.Headers["tenant-id"]);
        Assert.Equal(string.Empty, properties.Headers["empty-value"]);
    }

    [Fact]
    public void MapToBrokerProperties_WithoutHeaders_LeavesHeadersNull()
    {
        var metadata = new MessageMetadata(Guid.NewGuid(), DateTimeOffset.UtcNow);

        var properties = RabbitMqMessagePropertiesMapper.MapToBrokerProperties(
            "events/clients/client-created",
            metadata);

        Assert.Null(properties.Headers);
    }

    [Fact]
    public void MapToAsyncomniaProperties_WithoutHeaders_ReturnsEmptyHeaders()
    {
        var metadata = RabbitMqMessagePropertiesMapper.MapToAsyncomniaProperties(CreateValidProperties());

        Assert.Empty(metadata.Headers);
    }

    [Fact]
    public void MapToAsyncomniaProperties_WithHeaders_ReadsUtf8BytesAndStrings()
    {
        var properties = CreateValidProperties();
        properties.Headers = new Dictionary<string, object?>
        {
            // RabbitMQ.Client returns AMQP long strings as raw UTF-8 bytes
            ["tenant-id"] = Encoding.UTF8.GetBytes("acme"),
            ["user-name"] = Encoding.UTF8.GetBytes("Zażółć gęślą jaźń"),
            ["in-process"] = "value"
        };

        var metadata = RabbitMqMessagePropertiesMapper.MapToAsyncomniaProperties(properties);

        Assert.Equal(3, metadata.Headers.Count);
        Assert.Equal("acme", metadata.Headers["tenant-id"]);
        Assert.Equal("Zażółć gęślą jaźń", metadata.Headers["user-name"]);
        Assert.Equal("value", metadata.Headers["in-process"]);
    }

    [Fact]
    public void MapToAsyncomniaProperties_SkipsReservedAndUnsupportedHeaders()
    {
        var properties = CreateValidProperties();
        properties.Headers = new Dictionary<string, object?>
        {
            ["tenant-id"] = Encoding.UTF8.GetBytes("acme"),
            ["x-asyncomnia-broker-retry"] = 2,
            ["x-asyncomnia-dead-letter-reason"] = Encoding.UTF8.GetBytes("processing-failed"),
            ["X-Custom"] = Encoding.UTF8.GetBytes("upper-case-prefix"),
            ["x-death"] = new List<object?>(),
            ["numeric"] = 42,
            ["boolean"] = true,
            ["null-value"] = null
        };

        var metadata = RabbitMqMessagePropertiesMapper.MapToAsyncomniaProperties(properties);

        var header = Assert.Single(metadata.Headers);
        Assert.Equal("tenant-id", header.Key);
        Assert.Equal("acme", header.Value);
    }

    [Fact]
    public void MapToAsyncomniaProperties_WhenOnlyReservedHeadersArePresent_ReturnsEmptyHeaders()
    {
        var properties = CreateValidProperties();
        properties.Headers = new Dictionary<string, object?>
        {
            ["x-asyncomnia-broker-retry"] = 1
        };

        var metadata = RabbitMqMessagePropertiesMapper.MapToAsyncomniaProperties(properties);

        Assert.Empty(metadata.Headers);
    }

    [Fact]
    public void MapToBrokerAndBack_PreservesHeaders()
    {
        var metadata = new MessageMetadata(Guid.NewGuid(), DateTimeOffset.UtcNow)
        {
            Headers = new Dictionary<string, string> { ["tenant-id"] = "acme" }
        };

        var properties = RabbitMqMessagePropertiesMapper.MapToBrokerProperties(
            "events/clients/client-created",
            metadata);
        var roundTripped = RabbitMqMessagePropertiesMapper.MapToAsyncomniaProperties(properties);

        Assert.Equal(metadata.Headers, roundTripped.Headers);
    }

    private static BasicProperties CreateValidProperties()
    {
        return new BasicProperties
        {
            MessageId = Guid.NewGuid().ToString("D"),
            CorrelationId = Guid.NewGuid().ToString("D"),
            Timestamp = new AmqpTimestamp(DateTimeOffset.UtcNow.ToUnixTimeSeconds())
        };
    }
}
