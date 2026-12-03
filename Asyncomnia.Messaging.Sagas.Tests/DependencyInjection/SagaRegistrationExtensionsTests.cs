using System.Text.Json.Nodes;
using Asyncomnia.Messaging.Configuration;
using Asyncomnia.Messaging.DependencyInjection;
using Asyncomnia.Messaging.Handlers;
using Asyncomnia.Messaging.Inbound;
using Asyncomnia.Messaging.Sagas.Configuration;
using Asyncomnia.Messaging.Sagas.DependencyInjection;
using Asyncomnia.Messaging.Sagas.Persistence;
using Asyncomnia.Messaging.Sagas.Persistence.Definitions;
using Asyncomnia.Messaging.Sagas.Persistence.Retention;
using Asyncomnia.Messaging.Sagas.Runtime;
using Asyncomnia.Messaging.Sagas.StateMachine;
using Asyncomnia.Messaging.Sagas.Tests.TestDoubles;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;

namespace Asyncomnia.Messaging.Sagas.Tests.DependencyInjection;

public sealed class SagaRegistrationExtensionsTests
{
    private const string SagaName = "tests/registration";

    [Fact]
    public void RegisterAsyncomniaSaga_WhenBuilderIsNull_ThrowsArgumentNullException()
    {
        AsyncomniaMessagingBuilder builder = null!;

        var exception = Assert.Throws<ArgumentNullException>(() =>
            builder.RegisterAsyncomniaSaga<RegistrationStateMachine, TestSagaInstance>(SagaName));

        Assert.Equal("builder", exception.ParamName);
    }

    [Fact]
    public void RegisterAsyncomniaSaga_ReturnsSameBuilderAndRegistersStateMachineAndRuntime()
    {
        var services = new ServiceCollection();
        var builder = services.AddAsyncomniaMessaging();

        var returnedBuilder = builder.RegisterAsyncomniaSaga<RegistrationStateMachine, TestSagaInstance>(SagaName);

        Assert.Same(builder, returnedBuilder);

        var stateMachineRegistration = Assert.Single(
            services,
            descriptor => descriptor.ServiceType == typeof(RegistrationStateMachine));
        Assert.Equal(ServiceLifetime.Singleton, stateMachineRegistration.Lifetime);
        Assert.IsType<RegistrationStateMachine>(stateMachineRegistration.ImplementationInstance);

        var runtimeRegistration = Assert.Single(
            services,
            descriptor => descriptor.ServiceType == typeof(SagaRuntime<RegistrationStateMachine, TestSagaInstance>));
        Assert.Equal(ServiceLifetime.Scoped, runtimeRegistration.Lifetime);
    }

    [Fact]
    public void RegisterAsyncomniaSaga_RegistersEventAndCommandAdaptersAsScopedServices()
    {
        var services = new ServiceCollection();
        var builder = services.AddAsyncomniaMessaging();

        builder.RegisterAsyncomniaSaga<RegistrationStateMachine, TestSagaInstance>(SagaName);

        var eventHandlerRegistration = Assert.Single(
            services,
            descriptor => descriptor.ServiceType == typeof(IEventHandler<TestEvent>));
        Assert.Equal(ServiceLifetime.Scoped, eventHandlerRegistration.Lifetime);
        Assert.Equal(
            typeof(SagaEventHandler<RegistrationStateMachine, TestSagaInstance, TestEvent>),
            eventHandlerRegistration.ImplementationType);

        var commandHandlerRegistration = Assert.Single(
            services,
            descriptor => descriptor.ServiceType == typeof(ICommandHandler<TestCommand>));
        Assert.Equal(ServiceLifetime.Scoped, commandHandlerRegistration.Lifetime);
        Assert.Equal(
            typeof(SagaCommandHandler<RegistrationStateMachine, TestSagaInstance, TestCommand>),
            commandHandlerRegistration.ImplementationType);
    }

    [Fact]
    public void RegisterAsyncomniaSaga_RegisteredAdaptersCanBeResolvedFromScope()
    {
        var services = new ServiceCollection();
        services.AddSingleton<ISagaRepository<TestSagaInstance>>(
            new StubSagaRepository<TestSagaInstance>());
        services
            .AddAsyncomniaMessaging()
            .RegisterAsyncomniaSaga<RegistrationStateMachine, TestSagaInstance>(SagaName);
        using var provider = services.BuildServiceProvider();
        using var firstScope = provider.CreateScope();
        using var secondScope = provider.CreateScope();

        var eventHandler = firstScope.ServiceProvider.GetRequiredService<IEventHandler<TestEvent>>();
        var commandHandler = firstScope.ServiceProvider.GetRequiredService<ICommandHandler<TestCommand>>();
        var firstRuntime = firstScope.ServiceProvider
            .GetRequiredService<SagaRuntime<RegistrationStateMachine, TestSagaInstance>>();
        var secondRuntime = secondScope.ServiceProvider
            .GetRequiredService<SagaRuntime<RegistrationStateMachine, TestSagaInstance>>();
        var firstStateMachine = firstScope.ServiceProvider.GetRequiredService<RegistrationStateMachine>();
        var secondStateMachine = secondScope.ServiceProvider.GetRequiredService<RegistrationStateMachine>();

        Assert.IsType<SagaEventHandler<RegistrationStateMachine, TestSagaInstance, TestEvent>>(eventHandler);
        Assert.IsType<SagaCommandHandler<RegistrationStateMachine, TestSagaInstance, TestCommand>>(commandHandler);
        Assert.NotSame(firstRuntime, secondRuntime);
        Assert.Same(firstStateMachine, secondStateMachine);
    }

    [Fact]
    public void RegisterAsyncomniaSaga_AddsMessagesToHandlerCatalog()
    {
        var services = new ServiceCollection();
        services
            .AddAsyncomniaMessaging()
            .RegisterAsyncomniaSaga<RegistrationStateMachine, TestSagaInstance>(SagaName);

        using var provider = services.BuildServiceProvider();
        var catalog = provider.GetRequiredService<IMessageHandlerCatalog>();

        Assert.Contains(typeof(TestEvent), catalog.EventTypes);
        Assert.Contains(typeof(TestCommand), catalog.CommandTypes);
    }

    [Fact]
    public void RegisterAsyncomniaSaga_RegistersOneDispatchDescriptorPerMessageType()
    {
        var services = new ServiceCollection();
        var builder = services.AddAsyncomniaMessaging();

        builder.RegisterAsyncomniaSaga<RegistrationStateMachine, TestSagaInstance>(SagaName);

        var descriptors = services
            .Where(descriptor => descriptor.ServiceType == typeof(MessageDispatchDescriptor))
            .Select(descriptor => Assert.IsType<MessageDispatchDescriptor>(descriptor.ImplementationInstance))
            .ToArray();

        Assert.Equal(2, descriptors.Length);
        Assert.Contains(descriptors, descriptor => descriptor.MessageType == typeof(TestEvent));
        Assert.Contains(descriptors, descriptor => descriptor.MessageType == typeof(TestCommand));
    }

    [Fact]
    public void RegisterAsyncomniaSaga_CalledTwiceForSameInstanceType_ThrowsWithoutAdditionalRegistrations()
    {
        var services = new ServiceCollection();
        var builder = services.AddAsyncomniaMessaging();

        builder.RegisterAsyncomniaSaga<RegistrationStateMachine, TestSagaInstance>(SagaName);
        var descriptorCount = services.Count;

        var exception = Assert.Throws<InvalidOperationException>(() =>
            builder.RegisterAsyncomniaSaga<RegistrationStateMachine, TestSagaInstance>("tests/other-name"));

        Assert.Contains(typeof(TestSagaInstance).ToString(), exception.Message);
        Assert.Equal(descriptorCount, services.Count);
    }

    [Fact]
    public void RegisterAsyncomniaSaga_WhenTwoSagasConsumeSameEvent_RegistersBothHandlersAndSharedMetadataOnce()
    {
        var services = new ServiceCollection();
        var builder = services.AddAsyncomniaMessaging();

        builder.RegisterAsyncomniaSaga<RegistrationStateMachine, TestSagaInstance>(SagaName);
        builder.RegisterAsyncomniaSaga<SecondEventStateMachine, SecondSagaInstance>("tests/second");

        Assert.Equal(
            2,
            services.Count(descriptor => descriptor.ServiceType == typeof(IEventHandler<TestEvent>)));
        Assert.Single(
            services.Where(descriptor => descriptor.ServiceType == typeof(MessageHandlerRegistration))
                .Select(descriptor => Assert.IsType<MessageHandlerRegistration>(descriptor.ImplementationInstance))
                .Where(registration => registration.MessageType == typeof(TestEvent)));
        Assert.Single(
            services.Where(descriptor => descriptor.ServiceType == typeof(MessageDispatchDescriptor))
                .Select(descriptor => Assert.IsType<MessageDispatchDescriptor>(descriptor.ImplementationInstance))
                .Where(descriptor => descriptor.MessageType == typeof(TestEvent)));
    }

    [Fact]
    public void RegisterAsyncomniaSaga_RegistersDefinitionUnderBothContractsAndResolvesUpcasterDependencies()
    {
        var services = new ServiceCollection();
        services.AddSingleton(new UpcasterDependency("dependency-value"));
        var builder = services.AddAsyncomniaMessaging();

        builder.RegisterAsyncomniaSaga<RegistrationStateMachine, TestSagaInstance>(
            SagaName,
            configuration =>
            {
                configuration.DataVersion = 2;
                configuration.AddUpcaster<DependencyUpcaster>();
            });
        using var provider = services.BuildServiceProvider();

        var genericDefinition = provider.GetRequiredService<ISagaDefinition<TestSagaInstance>>();
        var globalDefinition = Assert.Single(provider.GetServices<ISagaDefinition>());
        var snapshot = genericDefinition.Upcast(
            new SagaInstanceSnapshot("Initial", new JsonObject()),
            1);

        Assert.Same(genericDefinition, globalDefinition);
        Assert.Equal(SagaName, genericDefinition.SagaName);
        Assert.Equal(2, genericDefinition.DataVersion);
        Assert.Equal("dependency-value", snapshot.Data["dependency"]?.GetValue<string>());
    }

    [Fact]
    public void RegisterAsyncomniaSaga_WhenDifferentSagaTypesUseSameName_StartupValidationFails()
    {
        var services = new ServiceCollection();
        services.AddSingleton<InboxFeatureRegistration>();
        services.AddSingleton<OutboxFeatureRegistration>();
        var builder = services.AddAsyncomniaMessaging();
        builder.RegisterAsyncomniaSaga<RegistrationStateMachine, TestSagaInstance>(SagaName);
        builder.RegisterAsyncomniaSaga<SecondEventStateMachine, SecondSagaInstance>(SagaName);
        using var provider = services.BuildServiceProvider();

        var exception = Assert.Throws<OptionsValidationException>(() =>
            provider.GetRequiredService<IStartupValidator>().Validate());

        var failure = Assert.Single(exception.Failures);
        Assert.Contains(SagaName, failure);
        Assert.Contains("duplicated names", failure);
    }

    [Fact]
    public void RegisterAsyncomniaSaga_WhenUpcasterChainContainsGap_StartupValidationFails()
    {
        var services = new ServiceCollection();
        services.AddSingleton<InboxFeatureRegistration>();
        services.AddSingleton<OutboxFeatureRegistration>();
        services
            .AddAsyncomniaMessaging()
            .RegisterAsyncomniaSaga<RegistrationStateMachine, TestSagaInstance>(
                SagaName,
                configuration =>
                {
                    configuration.DataVersion = 3;
                    configuration.AddUpcaster<PassThroughV1Upcaster>();
                });
        using var provider = services.BuildServiceProvider();

        var exception = Assert.Throws<OptionsValidationException>(() =>
            provider.GetRequiredService<IStartupValidator>().Validate());

        Assert.Contains(exception.Failures, failure =>
            failure.Contains("missing upcasters") && failure.Contains("2"));
    }

    [Theory]
    [InlineData("")]
    [InlineData(" ")]
    [InlineData("Orders/submission")]
    [InlineData("orders submission")]
    [InlineData("orders@submission")]
    public void RegisterAsyncomniaSaga_WhenSagaNameIsInvalid_ThrowsWithoutChangingServices(
        string sagaName)
    {
        var services = new ServiceCollection();
        var builder = new AsyncomniaMessagingBuilder(services);

        var exception = Assert.Throws<ArgumentException>(() =>
            builder.RegisterAsyncomniaSaga<RegistrationStateMachine, TestSagaInstance>(sagaName));

        Assert.Equal("sagaName", exception.ParamName);
        Assert.Empty(services);
    }

    [Fact]
    public void RegisterAsyncomniaSaga_WhenSagaNameIsTooLong_ThrowsWithoutChangingServices()
    {
        var services = new ServiceCollection();
        var builder = new AsyncomniaMessagingBuilder(services);

        var exception = Assert.Throws<ArgumentException>(() =>
            builder.RegisterAsyncomniaSaga<RegistrationStateMachine, TestSagaInstance>(new string('a', 129)));

        Assert.Equal("sagaName", exception.ParamName);
        Assert.Empty(services);
    }

    [Fact]
    public void RegisterAsyncomniaSaga_WhenMessageImplementsEventAndCommand_ThrowsWithoutChangingServices()
    {
        var services = new ServiceCollection();
        var builder = new AsyncomniaMessagingBuilder(services);

        var exception = Assert.Throws<InvalidOperationException>(() =>
            builder.RegisterAsyncomniaSaga<ConflictingMessageStateMachine, TestSagaInstance>(SagaName));

        Assert.Contains(typeof(ConflictingMessageStateMachine).FullName!, exception.Message);
        Assert.Contains(typeof(ConflictingMessage).FullName!, exception.Message);
        Assert.Contains("both an event and a command", exception.Message);
        Assert.Empty(services);
    }

    [Fact]
    public void RegisterAsyncomniaSaga_WhenMessageIsNeitherEventNorCommand_ThrowsWithoutChangingServices()
    {
        var services = new ServiceCollection();
        var builder = new AsyncomniaMessagingBuilder(services);

        var exception = Assert.Throws<InvalidOperationException>(() =>
            builder.RegisterAsyncomniaSaga<UnsupportedMessageStateMachine, TestSagaInstance>(SagaName));

        Assert.Contains(typeof(UnsupportedMessageStateMachine).FullName!, exception.Message);
        Assert.Contains(typeof(UnsupportedMessage).FullName!, exception.Message);
        Assert.Contains("neither IEvent nor ICommand", exception.Message);
        Assert.Empty(services);
    }

    private sealed class RegistrationStateMachine : AsyncomniaStateMachine<TestSagaInstance>
    {
        public RegistrationStateMachine()
        {
            var testEvent = Event<TestEvent>(configuration =>
                configuration.CorrelateById(message => message.SagaId));
            var testCommand = Event<TestCommand>(configuration =>
                configuration.CorrelateById(message => message.SagaId));

            Initially(When(testEvent), When(testCommand));
        }
    }

    private sealed class SecondSagaInstance : AsyncomniaSagaInstance;

    internal sealed record UpcasterDependency(string Value);

    internal sealed class DependencyUpcaster : ISagaUpcaster<TestSagaInstance>
    {
        private readonly UpcasterDependency _dependency;

        public DependencyUpcaster(UpcasterDependency dependency)
        {
            _dependency = dependency;
        }

        public int FromVersion => 1;

        public SagaInstanceSnapshot Upcast(SagaInstanceSnapshot snapshot)
        {
            snapshot.Data["dependency"] = _dependency.Value;
            return snapshot;
        }
    }

    internal sealed class PassThroughV1Upcaster : ISagaUpcaster<TestSagaInstance>
    {
        public PassThroughV1Upcaster()
        { }

        public int FromVersion => 1;

        public SagaInstanceSnapshot Upcast(SagaInstanceSnapshot snapshot)
        {
            return snapshot;
        }
    }

    private sealed class SecondEventStateMachine : AsyncomniaStateMachine<SecondSagaInstance>
    {
        public SecondEventStateMachine()
        {
            var testEvent = Event<TestEvent>(configuration =>
                configuration.CorrelateById(message => message.SagaId));

            Initially(When(testEvent));
        }
    }

    private sealed record ConflictingMessage(Guid SagaId) : IEvent, ICommand;

    private sealed class ConflictingMessageStateMachine : AsyncomniaStateMachine<TestSagaInstance>
    {
        public ConflictingMessageStateMachine()
        {
            Event<ConflictingMessage>(configuration =>
                configuration.CorrelateById(message => message.SagaId));
        }
    }

    private sealed record UnsupportedMessage(Guid SagaId) : IMessage;

    private sealed class UnsupportedMessageStateMachine : AsyncomniaStateMachine<TestSagaInstance>
    {
        public UnsupportedMessageStateMachine()
        {
            Event<UnsupportedMessage>(configuration =>
                configuration.CorrelateById(message => message.SagaId));
        }
    }
}
