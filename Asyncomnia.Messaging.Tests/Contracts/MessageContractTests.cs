using Asyncomnia.Messaging.Contracts;

namespace Asyncomnia.Messaging.Tests.Contracts;

public sealed class MessageContractTests
{
    [Fact]
    public void Id_ForEvent_CombinesEventsKindGroupAndName()
    {
        var contract = new MessageContract(MessageKind.Event, "clients", "client-created");

        Assert.Equal("events/clients/client-created", contract.Id);
    }

    [Fact]
    public void Id_ForCommand_CombinesCommandsKindGroupAndName()
    {
        var contract = new MessageContract(MessageKind.Command, "jobs", "start-job");

        Assert.Equal("commands/jobs/start-job", contract.Id);
    }

    [Theory]
    [InlineData("events/clients/client-created", true, "clients", "client-created")]
    [InlineData("commands/jobs/start-job", false, "jobs", "start-job")]
    public void Parse_WithValidId_ReturnsContract(string id, bool isEvent, string group, string name)
    {
        var contract = MessageContract.Parse(id);

        var expectedKind = isEvent ? MessageKind.Event : MessageKind.Command;
        Assert.Equal(new MessageContract(expectedKind, group, name), contract);
        Assert.Equal(id, contract.Id);
    }

    [Theory]
    [InlineData("Tests.ClientCreatedEvent, Tests")]
    [InlineData("events/clients")]
    [InlineData("events/clients/client-created/extra")]
    [InlineData("events//client-created")]
    [InlineData("events/clients/ ")]
    [InlineData("queries/clients/client-created")]
    [InlineData("Events/clients/client-created")]
    public void Parse_WithInvalidId_ThrowsFormatException(string id)
    {
        Assert.Throws<FormatException>(() => MessageContract.Parse(id));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData(" ")]
    public void Parse_WithEmptyId_ThrowsArgumentException(string? id)
    {
        Assert.ThrowsAny<ArgumentException>(() => MessageContract.Parse(id!));
    }
}
