using Asyncomnia.Messaging.Sagas.Persistence.Definitions;
using Asyncomnia.Messaging.Sagas.StateMachine;
using Microsoft.Extensions.DependencyInjection;

namespace Asyncomnia.Messaging.Sagas.Configuration;

public sealed class SagaDefinitionConfiguration<TSagaInstance> where TSagaInstance : AsyncomniaSagaInstance
{
    private readonly IServiceCollection _services;

    public int DataVersion { get; set; } = 1;

    internal SagaDefinitionConfiguration(IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);
        _services = services;
    }

    public void AddUpcaster<TUpcaster>() where TUpcaster : class, ISagaUpcaster<TSagaInstance>
    {
        _services.AddSingleton<ISagaUpcaster<TSagaInstance>, TUpcaster>();
    }
}
