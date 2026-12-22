using System.Text;
using Asyncomnia.Messaging.DependencyInjection;
using Asyncomnia.Messaging.Outbound;
using Asyncomnia.Messaging.Tests.TestDoubles;
using Asyncomnia.Messaging.Transport;
using Microsoft.Extensions.DependencyInjection;

namespace Asyncomnia.Messaging.Tests.Transport;

public sealed class TransportMessagePipelineTests
{
    [Fact]
    public async Task PublishAsync_ForwardsEventContractBodyMetadataAndCancellationTokenToTransport()
    {
        await using var provider = CreateProvider(out var transport);
        await using var scope = provider.CreateAsyncScope();
        var pipeline = scope.ServiceProvider.GetRequiredService<IOutboundMessagePipeline>();
        var @event = new TestEvent("value");
        var envelope = TestEnvelopeFactory.Create(@event);
        using var cancellationTokenSource = new CancellationTokenSource();

        await pipeline.PublishAsync(envelope, cancellationTokenSource.Token);

        Assert.NotNull(transport.Message);
        Assert.Equal("events/tests/test-event", transport.Message.ContractType);
        Assert.Equal("{\"value\":\"value\"}", Encoding.UTF8.GetString(transport.Message.Body.Span));
        Assert.Same(envelope.Metadata, transport.Message.Metadata);
        Assert.Equal(cancellationTokenSource.Token, transport.CancellationToken);
        Assert.Equal(1, transport.DispatchCalls);
    }

    [Fact]
    public async Task SendAsync_ForwardsCommandContractBodyMetadataAndCancellationTokenToTransport()
    {
        await using var provider = CreateProvider(out var transport);
        await using var scope = provider.CreateAsyncScope();
        var pipeline = scope.ServiceProvider.GetRequiredService<IOutboundMessagePipeline>();
        var command = new TestCommand("value");
        var envelope = TestEnvelopeFactory.Create(command);
        using var cancellationTokenSource = new CancellationTokenSource();

        await pipeline.SendAsync(envelope, cancellationTokenSource.Token);

        Assert.NotNull(transport.Message);
        Assert.Equal("commands/tests/test-command", transport.Message.ContractType);
        Assert.Equal("{\"value\":\"value\"}", Encoding.UTF8.GetString(transport.Message.Body.Span));
        Assert.Same(envelope.Metadata, transport.Message.Metadata);
        Assert.Equal(cancellationTokenSource.Token, transport.CancellationToken);
        Assert.Equal(1, transport.DispatchCalls);
    }

    [Fact]
    public async Task PublishAsync_WhenMessageDoesNotDeclareContract_ThrowsWithoutDispatching()
    {
        await using var provider = CreateProvider(out var transport);
        await using var scope = provider.CreateAsyncScope();
        var pipeline = scope.ServiceProvider.GetRequiredService<IOutboundMessagePipeline>();
        var envelope = TestEnvelopeFactory.Create(new EventWithoutContract());

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(
            () => pipeline.PublishAsync(envelope));

        Assert.Contains(nameof(MessageContractAttribute), exception.Message);
        Assert.Equal(0, transport.DispatchCalls);
    }

    private static ServiceProvider CreateProvider(out CapturingOutboundMessageTransport transport)
    {
        var services = new ServiceCollection();
        transport = new CapturingOutboundMessageTransport();

        services.AddSingleton<IOutboundTransport>(transport);
        services.AddAsyncomniaMessaging();

        return services.BuildServiceProvider();
    }

    private sealed record EventWithoutContract : IEvent;
}
