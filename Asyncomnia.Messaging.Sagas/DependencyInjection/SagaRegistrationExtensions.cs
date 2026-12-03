using System.Reflection;
using Asyncomnia.Messaging.Configuration;
using Asyncomnia.Messaging.Handlers;
using Asyncomnia.Messaging.Inbound;
using Asyncomnia.Messaging.Sagas.Configuration;
using Asyncomnia.Messaging.Sagas.Persistence.Definitions;
using Asyncomnia.Messaging.Sagas.Persistence.Retention;
using Asyncomnia.Messaging.Sagas.Runtime;
using Asyncomnia.Messaging.Sagas.StateMachine;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;

namespace Asyncomnia.Messaging.Sagas.DependencyInjection;

public static class SagaRegistrationExtensions
{
    private static readonly MethodInfo CreateEventDescriptor = typeof(MessageDispatchDescriptorFactory)
        .GetMethod(nameof(MessageDispatchDescriptorFactory.CreateEvent)) ?? throw new InvalidOperationException($"Could not find method '{nameof(MessageDispatchDescriptorFactory.CreateEvent)}' on '{typeof(MessageDispatchDescriptorFactory).FullName}'.");

    private static readonly MethodInfo CreateCommandDescriptor = typeof(MessageDispatchDescriptorFactory)
        .GetMethod(nameof(MessageDispatchDescriptorFactory.CreateCommand)) ?? throw new InvalidOperationException($"Could not find method '{nameof(MessageDispatchDescriptorFactory.CreateCommand)}' on '{typeof(MessageDispatchDescriptorFactory).FullName}'.");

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
        var messageTypes = stateMachine.MessageTypes;

        var conflictingMessageType = messageTypes.FirstOrDefault(t =>
            typeof(ICommand).IsAssignableFrom(t) && typeof(IEvent).IsAssignableFrom(t));

        if (conflictingMessageType is not null)
        {
            throw new InvalidOperationException($"Saga state machine '{typeof(TStateMachine).FullName}' registers message type '{conflictingMessageType.FullName}' as both an event and a command. A saga message must implement exactly one of these interfaces.");
        }

        var unsupportedMessageType = messageTypes.FirstOrDefault(t =>
            !typeof(ICommand).IsAssignableFrom(t) && !typeof(IEvent).IsAssignableFrom(t));

        if (unsupportedMessageType is not null)
        {
            throw new InvalidOperationException($"Saga state machine '{typeof(TStateMachine).FullName}' registers message type '{unsupportedMessageType.FullName}', which implements neither IEvent nor ICommand.");
        }

        // StateMachine should be singletone
        builder.Services.AddSingleton(stateMachine);

        // Runtime should be scoped, its dependent on sagaRepository
        // also DSL inside can invoke repositories (outbox, delayed) or resolve services from IServiceProvider
        builder.Services.AddScoped<SagaRuntime<TStateMachine, TSagaInstance>>();

        // Register SagaCommand/EventHandler for each type of command that saga is listening
        RegisterSagaHandlers<TStateMachine, TSagaInstance>(builder.Services, messageTypes);

        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<SagaOptions>, SagaOptionsValidator>());
        builder.Services.AddOptions<SagaOptions>().ValidateOnStart();

        builder.Services.TryAddScoped<SagaCleanupProcessor>();
        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, SagaCleanupBackgroundJob>());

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

    private static void RegisterSagaHandlers<TStateMachine, TSagaInstance>(IServiceCollection services, IReadOnlyList<Type> supportedSagaMessageTypes)
    {
        foreach (var messageType in supportedSagaMessageTypes)
        {
            var isEvent = typeof(IEvent).IsAssignableFrom(messageType);

            var handlerContractDefinition = isEvent
                ? typeof(IEventHandler<>)
                : typeof(ICommandHandler<>);

            var sagaHandlerDefinition = isEvent
                ? typeof(SagaEventHandler<,,>)
                : typeof(SagaCommandHandler<,,>);

            var descriptorFactory = isEvent ? CreateEventDescriptor : CreateCommandDescriptor;

            var messageKind = isEvent ? "event" : "command";

            var handlerContract = handlerContractDefinition.MakeGenericType(messageType);
            var sagaHandler = sagaHandlerDefinition.MakeGenericType(typeof(TStateMachine), typeof(TSagaInstance), messageType);

            services.TryAddEnumerable(ServiceDescriptor.Scoped(handlerContract, sagaHandler));
            services.TryAddMessageHandlerType(messageType);

            var descriptor = descriptorFactory.MakeGenericMethod(messageType).Invoke(null, null);

            if (descriptor is not MessageDispatchDescriptor typedDescriptor)
            {
                throw new InvalidOperationException($"Could not create a {messageKind} dispatch descriptor for message type '{messageType.FullName}' registered by saga state machine '{typeof(TStateMachine).FullName}'.");
            }

            services.TryAddMessageDispatchDescriptor(typedDescriptor);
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
