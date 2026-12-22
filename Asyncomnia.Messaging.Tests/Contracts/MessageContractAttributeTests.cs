namespace Asyncomnia.Messaging.Tests.Contracts;

public sealed class MessageContractAttributeTests
{
    [Theory]
    [InlineData("clients", "client-created")]
    [InlineData("billing.v2", "invoice_paid")]
    [InlineData("orders1", "order-created-2")]
    public void Constructor_WithValidValues_SetsGroupAndName(string group, string name)
    {
        var attribute = new MessageContractAttribute(group, name);

        Assert.Equal(group, attribute.Group);
        Assert.Equal(name, attribute.Name);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData(" ")]
    public void Constructor_WithEmptyGroup_ThrowsArgumentException(string? group)
    {
        var exception = Assert.ThrowsAny<ArgumentException>(
            () => new MessageContractAttribute(group!, "client-created"));

        Assert.Equal("group", exception.ParamName);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData(" ")]
    public void Constructor_WithEmptyName_ThrowsArgumentException(string? name)
    {
        var exception = Assert.ThrowsAny<ArgumentException>(
            () => new MessageContractAttribute("clients", name!));

        Assert.Equal("name", exception.ParamName);
    }

    [Theory]
    [InlineData("Clients")]
    [InlineData("clients/vip")]
    [InlineData("client created")]
    [InlineData("klienci-ł")]
    [InlineData("clients#")]
    public void Constructor_WithInvalidGroup_ThrowsArgumentException(string group)
    {
        var exception = Assert.Throws<ArgumentException>(
            () => new MessageContractAttribute(group, "client-created"));

        Assert.Equal("group", exception.ParamName);
    }

    [Theory]
    [InlineData("ClientCreated")]
    [InlineData("client/created")]
    [InlineData("client created")]
    public void Constructor_WithInvalidName_ThrowsArgumentException(string name)
    {
        var exception = Assert.Throws<ArgumentException>(
            () => new MessageContractAttribute("clients", name));

        Assert.Equal("name", exception.ParamName);
    }
}
