using Asyncomnia.Messaging.Dispatching;
using Asyncomnia.Messaging.Tests.TestDoubles;

namespace Asyncomnia.Messaging.Tests.Dispatching;

public sealed class MessageDispatchCatalogTests
{
    [Fact]
    public void RegisteredContract_IsListedInMessageTypesAndResolvesToItsDescriptor()
    {
        var expected = MessageDispatchDescriptorFactory.CreateEvent<TestEvent>();
        var catalog = new MessageDispatchCatalog([expected]);

        var found = catalog.TryGet("events/tests/test-event", out var descriptor);

        Assert.True(found);
        Assert.Same(expected, descriptor);
        Assert.Equal(typeof(TestEvent), Assert.Single(catalog.MessageTypes));
    }

    [Fact]
    public void TryGet_WithClrTypeName_ReturnsFalse()
    {
        var catalog = new MessageDispatchCatalog([MessageDispatchDescriptorFactory.CreateEvent<TestEvent>()]);

        var found = catalog.TryGet(
            $"{typeof(TestEvent).FullName}, {typeof(TestEvent).Assembly.GetName().Name}",
            out var descriptor);

        Assert.False(found);
        Assert.Null(descriptor);
    }

    [Fact]
    public void TryGet_WithUnknownContract_ReturnsFalse()
    {
        var catalog = new MessageDispatchCatalog([]);

        var found = catalog.TryGet("events/unknown/unknown-event", out var descriptor);

        Assert.False(found);
        Assert.Null(descriptor);
    }

    [Fact]
    public void Constructor_WithSameMessageTypeRegisteredTwice_Throws()
    {
        var first = MessageDispatchDescriptorFactory.CreateEvent<TestEvent>();
        var second = MessageDispatchDescriptorFactory.CreateEvent<TestEvent>();

        var exception = Assert.Throws<InvalidOperationException>(() => new MessageDispatchCatalog([first, second]));

        Assert.Contains("events/tests/test-event", exception.Message);
    }

    [Fact]
    public void Constructor_WhenDifferentTypesDeclareSameContract_ThrowsWithBothTypeNames()
    {
        var first = MessageDispatchDescriptorFactory.CreateEvent<TestEvent>();
        var second = MessageDispatchDescriptorFactory.CreateEvent<DuplicatedContractEvent>();

        var exception = Assert.Throws<InvalidOperationException>(() => new MessageDispatchCatalog([first, second]));

        Assert.Contains("events/tests/test-event", exception.Message);
        Assert.Contains(typeof(TestEvent).FullName!, exception.Message);
        Assert.Contains(typeof(DuplicatedContractEvent).FullName!, exception.Message);
    }

    [Fact]
    public void Constructor_WhenMessageTypeDoesNotDeclareContract_Throws()
    {
        var descriptor = MessageDispatchDescriptorFactory.CreateEvent<EventWithoutContract>();

        var exception = Assert.Throws<InvalidOperationException>(() => new MessageDispatchCatalog([descriptor]));

        Assert.Contains(nameof(MessageContractAttribute), exception.Message);
    }

    [MessageContract("tests", "test-event")]
    private sealed record DuplicatedContractEvent(string Value) : IEvent;

    private sealed record EventWithoutContract : IEvent;
}