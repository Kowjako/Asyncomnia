using Asyncomnia.Messaging.DependencyInjection;
using Asyncomnia.Messaging.Handlers;
using Asyncomnia.Messaging.Tests.TestDoubles;
using Microsoft.Extensions.DependencyInjection;

namespace Asyncomnia.Messaging.Tests.DependencyInjection;

public sealed class ConsumeFilterRegistrationExtensionsTests
{
    [Fact]
    public void RegisterConsumeFilter_ForMessageType_RegistersScopedFilterOnce()
    {
        var services = new ServiceCollection();

        services.AddAsyncomniaMessaging()
            .RegisterConsumeFilter<TestEvent, TestEventConsumeFilter>()
            .RegisterConsumeFilter<TestEvent, TestEventConsumeFilter>();

        var registration = Assert.Single(services, x => x.ServiceType == typeof(IConsumeFilter<TestEvent>));
        Assert.Equal(ServiceLifetime.Scoped, registration.Lifetime);
        Assert.Equal(typeof(TestEventConsumeFilter), registration.ImplementationType);
    }

    [Fact]
    public void RegisterConsumeFilter_ForAllMessages_RegistersScopedOpenGenericFilterOnce()
    {
        var services = new ServiceCollection();

        services.AddAsyncomniaMessaging()
            .RegisterConsumeFilter(typeof(OuterConsumeFilter<>))
            .RegisterConsumeFilter(typeof(OuterConsumeFilter<>));

        var registration = Assert.Single(services, x => x.ServiceType == typeof(IConsumeFilter<>));
        Assert.Equal(ServiceLifetime.Scoped, registration.Lifetime);
        Assert.Equal(typeof(OuterConsumeFilter<>), registration.ImplementationType);
    }

    [Theory]
    [InlineData(typeof(TestEventConsumeFilter))]
    [InlineData(typeof(OuterConsumeFilter<TestEvent>))]
    [InlineData(typeof(List<>))]
    [InlineData(typeof(string))]
    public void RegisterConsumeFilter_WhenTypeIsNotOpenGenericFilter_ThrowsArgumentException(Type filterType)
    {
        var builder = new ServiceCollection().AddAsyncomniaMessaging();

        var exception = Assert.Throws<ArgumentException>(() => builder.RegisterConsumeFilter(filterType));

        Assert.Equal("openGenericFilterType", exception.ParamName);
    }

    [Fact]
    public void RegisterConsumeFilter_WhenTypeIsNull_ThrowsArgumentNullException()
    {
        var builder = new ServiceCollection().AddAsyncomniaMessaging();

        Assert.Throws<ArgumentNullException>(() => builder.RegisterConsumeFilter(null!));
    }
}