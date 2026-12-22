using Asyncomnia.Messaging.Contracts;

namespace Asyncomnia.Messaging.Dispatching;

internal sealed record MessageDispatchDescriptor(
    Type MessageType,
    MessageContract Contract,
    Func<IServiceProvider, IMessage, MessageMetadata, CancellationToken, Task> InvokeHandlersAsync);