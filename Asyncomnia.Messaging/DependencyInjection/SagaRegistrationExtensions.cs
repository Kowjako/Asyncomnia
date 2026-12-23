using Asyncomnia.Messaging.Contracts;
using Asyncomnia.Messaging.Dispatching;
using Asyncomnia.Messaging.Handlers;
using Asyncomnia.Messaging.Retention;
using Asyncomnia.Messaging.Sagas;
using Asyncomnia.Messaging.Sagas.Persistence;
using Asyncomnia.Messaging.Sagas.Runtime;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;

namespace Asyncomnia.Messaging.DependencyInjection;

public static class SagaRegistrationExtensions
{
    public static AsyncomniaMessagingBuilder ConfigureSagas(this AsyncomniaMessagingBuilder builder, Action<SagaOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configure);

        builder.Services.AddOptions<SagaOptions>().Configure(configure);

        return builder;
    }

    public static AsyncomniaMessagingBuilder RegisterAsyncomniaSaga<TStateMachine, TSagaInstance>(this AsyncomniaMessagingBuilder builder, string sagaName,
        Action<SagaDefinitionConfiguration<TSagaInstance>>? definitionConfiguration = null)
        where TStateMachine : AsyncomniaStateMachine<TSagaInstance>, new()
        where TSagaInstance : AsyncomniaSagaInstance, new()
    {
        ArgumentNullException.ThrowIfNull(builder);

        ValidateSagaName(sagaName);

        if (builder.Services.Any(t => t.ServiceType == typeof(SagaDefinition<TSagaInstance>)))
        {
            throw new InvalidOperationException($"Saga definition for instance {typeof(TSagaInstance)} already registered");
        }

        var stateMachine = new TStateMachine();

        // Created before any registration, so an invalid saga message leaves the service collection unchanged
        var descriptors = stateMachine.MessageTypes
            .Select(messageType => CreateDispatchDescriptor<TStateMachine>(messageType))
            .ToArray();

        // StateMachine should be singletone
        builder.Services.AddSingleton(stateMachine);

        // Runtime should be scoped, its dependent on sagaRepository
        // also DSL inside can invoke repositories (outbox, delayed) or resolve services from IServiceProvider
        builder.Services.AddScoped<SagaRuntime<TStateMachine, TSagaInstance>>();

        // Register SagaCommand/EventHandler for each type of command that saga is listening
        RegisterSagaHandlers<TStateMachine, TSagaInstance>(builder.Services, descriptors);

        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<SagaOptions>, SagaOptionsValidator>());
        builder.Services.AddOptions<SagaOptions>().ValidateOnStart();

        builder.Services.AddRetention<SagaOptions>();

        // Register Saga Definition
        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<SagaOptions>, SagaDefinitionValidator<TSagaInstance>>());

        var configuration = new SagaDefinitionConfiguration<TSagaInstance>(builder.Services);
        definitionConfiguration?.Invoke(configuration);

        builder.Services.AddSingleton(sp => new SagaDefinition<TSagaInstance>(sagaName, configuration.DataVersion,
            sp.GetServices<ISagaUpcaster<TSagaInstance>>()));

        builder.Services.AddSingleton<ISagaDefinition<TSagaInstance>>(sp => sp.GetRequiredService<SagaDefinition<TSagaInstance>>());
        builder.Services.AddSingleton<ISagaDefinition>(sp => sp.GetRequiredService<SagaDefinition<TSagaInstance>>());

        return builder;
    }

    private static void RegisterSagaHandlers<TStateMachine, TSagaInstance>(IServiceCollection services, IReadOnlyList<MessageDispatchDescriptor> descriptors)
    {
        foreach (var descriptor in descriptors)
        {
            var isEvent = descriptor.Contract.Kind == MessageKind.Event;

            var handlerContractDefinition = isEvent
                ? typeof(IEventHandler<>)
                : typeof(ICommandHandler<>);

            var sagaHandlerDefinition = isEvent
                ? typeof(SagaEventHandler<,,>)
                : typeof(SagaCommandHandler<,,>);

            var handlerContract = handlerContractDefinition.MakeGenericType(descriptor.MessageType);
            var sagaHandler = sagaHandlerDefinition.MakeGenericType(typeof(TStateMachine), typeof(TSagaInstance), descriptor.MessageType);

            services.TryAddEnumerable(ServiceDescriptor.Scoped(handlerContract, sagaHandler));
            services.TryAddMessageDispatchDescriptor(descriptor);
        }
    }

    // Message rules (exactly one of IEvent/ICommand, [MessageContract]) are owned by the contract resolver;
    // here they only get the saga context, so the error points to the state machine that registers the message
    private static MessageDispatchDescriptor CreateDispatchDescriptor<TStateMachine>(Type messageType)
    {
        try
        {
            return MessageDispatchDescriptorFactory.Create(messageType);
        }
        catch (InvalidOperationException exception)
        {
            throw new InvalidOperationException(
                $"Saga state machine '{typeof(TStateMachine).FullName}' cannot register message type '{messageType.FullName}': {exception.Message}",
                exception);
        }
    }

    private static void ValidateSagaName(string sagaName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sagaName);

        if (sagaName.Length > 128)
        {
            throw new ArgumentException("Saga name can be up to 128 characters", nameof(sagaName));
        }

        if (!sagaName.All(IsAllowedSagaNameChar))
        {
            throw new ArgumentException("Saga name can contain only ASCII lowercase letters, digits, '/', '-', '_', and '.'", nameof(sagaName));
        }
    }

    private static bool IsAllowedSagaNameChar(char c) =>
        char.IsAsciiLetterLower(c) ||
        char.IsAsciiDigit(c) ||
        c is '/' or '-' or '_' or '.';
}
