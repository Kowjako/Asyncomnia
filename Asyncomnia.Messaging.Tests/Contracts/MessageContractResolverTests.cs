using Asyncomnia.Messaging.Contracts;

namespace Asyncomnia.Messaging.Tests.Contracts;

public sealed class MessageContractResolverTests
{
    [Fact]
    public void Resolve_ForEvent_ReturnsEventContractFromAttribute()
    {
        var contract = MessageContractResolver.Resolve(typeof(RenamedClrEvent));

        Assert.Equal(new MessageContract(MessageKind.Event, "clients", "client-created"), contract);
    }

    [Fact]
    public void Resolve_ForCommand_ReturnsCommandContractFromAttribute()
    {
        var contract = MessageContractResolver.Resolve(typeof(ContractCommand));

        Assert.Equal(new MessageContract(MessageKind.Command, "jobs", "start-job"), contract);
    }

    [Fact]
    public void Resolve_DoesNotDependOnClrTypeName()
    {
        var contract = MessageContractResolver.Resolve(typeof(RenamedClrEvent));

        Assert.DoesNotContain(nameof(RenamedClrEvent), contract.Id);
        Assert.DoesNotContain(typeof(RenamedClrEvent).Namespace!, contract.Id);
    }

    [Fact]
    public void Resolve_ForDerivedType_DoesNotInheritBaseContract()
    {
        var exception = Assert.Throws<InvalidOperationException>(
            () => MessageContractResolver.Resolve(typeof(DerivedEventWithoutContract)));

        Assert.Contains(nameof(MessageContractAttribute), exception.Message);
    }

    [Fact]
    public void Resolve_WhenAttributeIsMissing_ThrowsInvalidOperationException()
    {
        var exception = Assert.Throws<InvalidOperationException>(
            () => MessageContractResolver.Resolve(typeof(EventWithoutContract)));

        Assert.Contains(typeof(EventWithoutContract).FullName!, exception.Message);
        Assert.Contains(nameof(MessageContractAttribute), exception.Message);
    }

    [Theory]
    [InlineData(typeof(AmbiguousMessage))]
    [InlineData(typeof(MessageWithoutKind))]
    public void Resolve_WhenTypeIsNotExactlyOneMessageKind_ThrowsInvalidOperationException(Type messageType)
    {
        var exception = Assert.Throws<InvalidOperationException>(
            () => MessageContractResolver.Resolve(messageType));

        Assert.Contains("exactly one", exception.Message);
    }

    [Fact]
    public void Resolve_WithNullType_ThrowsArgumentNullException()
    {
        Assert.Throws<ArgumentNullException>(() => MessageContractResolver.Resolve(null!));
    }

    [MessageContract("clients", "client-created")]
    private sealed record RenamedClrEvent : IEvent;

    [MessageContract("jobs", "start-job")]
    private sealed record ContractCommand : ICommand;

    [MessageContract("clients", "base-event")]
    private record BaseContractEvent : IEvent;

    private sealed record DerivedEventWithoutContract : BaseContractEvent;

    private sealed record EventWithoutContract : IEvent;

    [MessageContract("invalid", "ambiguous")]
    private sealed record AmbiguousMessage : IEvent, ICommand;

    [MessageContract("invalid", "without-kind")]
    private sealed record MessageWithoutKind : IMessage;
}
