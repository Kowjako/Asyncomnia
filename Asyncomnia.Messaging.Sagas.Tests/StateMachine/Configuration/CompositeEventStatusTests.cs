using System.Text.Json;
using Asyncomnia.Messaging.Sagas.StateMachine;
using Asyncomnia.Messaging.Sagas.StateMachine.Configuration.Composite;

namespace Asyncomnia.Messaging.Sagas.Tests.StateMachine.Configuration;

public sealed class CompositeEventStatusTests
{
    private static readonly JsonSerializerOptions SerializerOptions =
        new(JsonSerializerDefaults.Web);

    [Fact]
    public void TryComplete_WhenLastMissingBitIsSet_ReturnsTrueOnlyOnce()
    {
        var status = new CompositeEventStatus();

        Assert.False(status.TryComplete(1u, 7u));
        Assert.False(status.TryComplete(2u, 7u));
        Assert.True(status.TryComplete(4u, 7u));
        Assert.False(status.TryComplete(4u, 7u));

        Assert.Equal(7u, status.Mask);
    }

    [Fact]
    public void TryComplete_WhenSameIncompleteBitIsRepeated_DoesNotCompleteMask()
    {
        var status = new CompositeEventStatus();

        Assert.False(status.TryComplete(1u, 3u));
        Assert.False(status.TryComplete(1u, 3u));

        Assert.Equal(1u, status.Mask);
    }

    [Fact]
    public void TryComplete_WhenBitsArriveOutOfOrder_CompletesMask()
    {
        var status = new CompositeEventStatus();

        Assert.False(status.TryComplete(4u, 7u));
        Assert.False(status.TryComplete(1u, 7u));
        Assert.True(status.TryComplete(2u, 7u));

        Assert.Equal(7u, status.Mask);
    }

    [Fact]
    public void JsonRoundTrip_PreservesMaskWithPrivateSetter()
    {
        var saga = new SerializableCompositeSaga();
        saga.JoinStatus.TryComplete(1u, 3u);

        var json = JsonSerializer.Serialize(saga, SerializerOptions);
        var restored = JsonSerializer.Deserialize<SerializableCompositeSaga>(
            json,
            SerializerOptions);

        Assert.NotNull(restored);
        Assert.Equal(1u, restored.JoinStatus.Mask);
    }

    [Fact]
    public void Deserialize_WhenOlderJsonDoesNotContainStatus_KeepsInitializedStatus()
    {
        var restored = JsonSerializer.Deserialize<SerializableCompositeSaga>(
            "{}",
            SerializerOptions);

        Assert.NotNull(restored);
        Assert.NotNull(restored.JoinStatus);
        Assert.Equal(0u, restored.JoinStatus.Mask);
    }

    public sealed class SerializableCompositeSaga : AsyncomniaSagaInstance
    {
        public CompositeEventStatus JoinStatus { get; set; } = new();
    }
}
