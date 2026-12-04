using Asyncomnia.Messaging.Inbound;

namespace Asyncomnia.Messaging.Dispatching;

internal sealed record MessageDispatchDescriptor(
    Type MessageType,
    Func<IInboundMessagePipeline, InboundMessageContext, CancellationToken, Task> DispatchAsync);