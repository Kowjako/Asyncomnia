
using Asyncomnia.Messaging.Dispatching;

namespace Asyncomnia.Messaging.Inbound;

internal sealed class HandlerMessagePipeline(IMessageDispatchCatalog catalog, IServiceProvider serviceProvider) : IInboundMessagePipeline
{
    public Task HandleAsync(InboundMessageContext context, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(context);

        if (!catalog.TryGet(context.ContractType, out var descriptor) || descriptor is null)
        {
            throw new InvalidOperationException($"No handler is registered for message contract '{context.ContractType}'.");
        }

        return descriptor.InvokeHandlersAsync(serviceProvider, context.Message, context.Metadata, token);
    }
}