using System.Text.Json.Nodes;
using Asyncomnia.Messaging.Sagas.Persistence.Definitions;
using Asyncomnia.Messaging.Sagas.StateMachine;

namespace Asyncomnia.Messaging.Sagas.Tests.Persistence;

public sealed class SagaDefinitionTests
{
    [Fact]
    public void Upcast_WhenStoredVersionIsCurrent_ReturnsOriginalSnapshotWithoutInvokingUpcasters()
    {
        var invoked = false;
        var definition = CreateDefinition(
            2,
            new DelegateUpcaster(1, snapshot =>
            {
                invoked = true;
                return snapshot;
            }));
        var snapshot = new SagaInstanceSnapshot("Current", new JsonObject());

        var result = definition.Upcast(snapshot, 2);

        Assert.Same(snapshot, result);
        Assert.False(invoked);
    }

    [Fact]
    public void Upcast_WhenSnapshotIsOlder_ExecutesContinuousChainInVersionOrder()
    {
        var invokedVersions = new List<int>();
        var first = new DelegateUpcaster(1, snapshot =>
        {
            invokedVersions.Add(1);
            var data = new JsonObject
            {
                ["renamedValue"] = snapshot.Data["legacyValue"]?.GetValue<string>()
            };
            return new SagaInstanceSnapshot("Gathering", data);
        });
        var second = new DelegateUpcaster(2, snapshot =>
        {
            invokedVersions.Add(2);
            snapshot.Data["version"] = 3;
            return snapshot with { CurrentState = "Ready" };
        });
        var definition = CreateDefinition(3, second, first);
        var snapshot = new SagaInstanceSnapshot(
            "Legacy",
            new JsonObject { ["legacyValue"] = "expected" });

        var result = definition.Upcast(snapshot, 1);

        Assert.Equal([1, 2], invokedVersions);
        Assert.Equal("Ready", result.CurrentState);
        Assert.Equal("expected", result.Data["renamedValue"]?.GetValue<string>());
        Assert.Equal(3, result.Data["version"]?.GetValue<int>());
    }

    [Fact]
    public void Upcast_WhenStoredVersionIsNewerThanSupported_ThrowsInvalidOperationException()
    {
        var definition = CreateDefinition(2, new DelegateUpcaster(1, snapshot => snapshot));

        var exception = Assert.Throws<InvalidOperationException>(() =>
            definition.Upcast(new SagaInstanceSnapshot("Current", new JsonObject()), 3));

        Assert.Contains("tests/orders", exception.Message);
        Assert.Contains("version '3'", exception.Message);
        Assert.Contains("version '2'", exception.Message);
    }

    [Fact]
    public void Upcast_WhenChainContainsGap_ThrowsInvalidOperationException()
    {
        var definition = CreateDefinition(3, new DelegateUpcaster(1, snapshot => snapshot));

        var exception = Assert.Throws<InvalidOperationException>(() =>
            definition.Upcast(new SagaInstanceSnapshot("Legacy", new JsonObject()), 1));

        Assert.Contains("tests/orders", exception.Message);
        Assert.Contains("version '2'", exception.Message);
    }

    [Fact]
    public void Upcast_WhenUpcasterReturnsNull_ThrowsInvalidOperationException()
    {
        var definition = CreateDefinition(
            2,
            new DelegateUpcaster(1, _ => null!));

        var exception = Assert.Throws<InvalidOperationException>(() =>
            definition.Upcast(new SagaInstanceSnapshot("Legacy", new JsonObject()), 1));

        Assert.Contains("tests/orders", exception.Message);
        Assert.Contains("returned null", exception.Message);
    }

    private static SagaDefinition<TestSagaInstance> CreateDefinition(
        int dataVersion,
        params ISagaUpcaster<TestSagaInstance>[] upcasters)
    {
        return new SagaDefinition<TestSagaInstance>("tests/orders", dataVersion, upcasters);
    }

    private sealed class DelegateUpcaster(
        int fromVersion,
        Func<SagaInstanceSnapshot, SagaInstanceSnapshot> upcast)
        : ISagaUpcaster<TestSagaInstance>
    {
        public int FromVersion => fromVersion;

        public SagaInstanceSnapshot Upcast(SagaInstanceSnapshot snapshot)
        {
            return upcast(snapshot);
        }
    }

    private sealed class TestSagaInstance : AsyncomniaSagaInstance;
}
