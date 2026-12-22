using Asyncomnia.Messaging.Contracts;
using Asyncomnia.Messaging.Dispatching;
using Asyncomnia.Messaging.Inbound;
using Asyncomnia.Messaging.Inbox;
using Asyncomnia.Messaging.Tests.Reliability.TestDoubles;
using Microsoft.Extensions.DependencyInjection;
using Moq;

namespace Asyncomnia.Messaging.Tests.Reliability.Inbox;

public sealed class InboxMessagePipelineTests
{
    [Fact]
    public async Task HandleAsync_WhenMessageIsNew_CommitsAfterHandlerCompletes()
    {
        var utcNow = new DateTimeOffset(2026, 11, 12, 11, 0, 0, TimeSpan.Zero);
        var message = new TestOutboxEvent("value");
        var context = CreateContext(message);
        var transaction = new Mock<IInboundTransaction>(MockBehavior.Strict);
        var writer = new Mock<IInboxWriter>(MockBehavior.Strict);
        var handler = new Mock<IHandlerInvoker>(MockBehavior.Strict);
        var sequence = new MockSequence();
        InboxMessage? writtenMessage = null;
        using var cancellation = new CancellationTokenSource();

        transaction.InSequence(sequence)
            .Setup(x => x.BeginAsync(cancellation.Token))
            .Returns(Task.CompletedTask);
        writer.InSequence(sequence)
            .Setup(x => x.TryAddAsync(It.IsAny<InboxMessage>(), cancellation.Token))
            .Callback<InboxMessage, CancellationToken>((inboxMessage, _) =>
                writtenMessage = inboxMessage)
            .ReturnsAsync(true);
        handler.InSequence(sequence)
            .Setup(x => x.InvokeAsync(message, context.Metadata, cancellation.Token))
            .Returns(Task.CompletedTask);
        transaction.InSequence(sequence)
            .Setup(x => x.CommitAsync(cancellation.Token))
            .Returns(Task.CompletedTask);

        var pipeline = CreatePipeline(transaction, writer, handler, utcNow);

        await pipeline.HandleAsync(context, cancellation.Token);

        var inboxMessage = Assert.IsType<InboxMessage>(writtenMessage);
        Assert.Equal(context.Metadata.MessageId, inboxMessage.MessageId);
        Assert.Equal(context.ConsumerId, inboxMessage.ConsumerId);
        Assert.Equal(context.ContractType, inboxMessage.ContractType);
        Assert.Equal(utcNow, inboxMessage.ReceivedAt);
        transaction.Verify(x => x.RollbackAsync(It.IsAny<CancellationToken>()), Times.Never);
        transaction.VerifyAll();
        writer.VerifyAll();
        handler.VerifyAll();
    }

    [Fact]
    public async Task HandleAsync_ForCommand_WhenMessageIsNew_InvokesHandlerAndCommits()
    {
        var message = new TestOutboxCommand("value");
        var context = CreateContext(message);
        var transaction = new Mock<IInboundTransaction>(MockBehavior.Strict);
        var writer = new Mock<IInboxWriter>(MockBehavior.Strict);
        var handler = new Mock<IHandlerInvoker>(MockBehavior.Strict);
        var sequence = new MockSequence();

        transaction.InSequence(sequence)
            .Setup(x => x.BeginAsync(CancellationToken.None))
            .Returns(Task.CompletedTask);
        writer.InSequence(sequence)
            .Setup(x => x.TryAddAsync(It.IsAny<InboxMessage>(), CancellationToken.None))
            .ReturnsAsync(true);
        handler.InSequence(sequence)
            .Setup(x => x.InvokeAsync(message, context.Metadata, CancellationToken.None))
            .Returns(Task.CompletedTask);
        transaction.InSequence(sequence)
            .Setup(x => x.CommitAsync(CancellationToken.None))
            .Returns(Task.CompletedTask);
        var pipeline = CreatePipeline(
            transaction,
            writer,
            handler,
            DateTimeOffset.UtcNow);

        await pipeline.HandleAsync(context);

        transaction.Verify(x => x.RollbackAsync(It.IsAny<CancellationToken>()), Times.Never);
        transaction.VerifyAll();
        writer.VerifyAll();
        handler.VerifyAll();
    }

    [Fact]
    public async Task HandleAsync_WhenMessageIsDuplicate_SkipsHandlerAndRollsBack()
    {
        var transaction = new Mock<IInboundTransaction>(MockBehavior.Strict);
        var writer = new Mock<IInboxWriter>(MockBehavior.Strict);
        var handler = new Mock<IHandlerInvoker>(MockBehavior.Strict);
        var sequence = new MockSequence();

        transaction.InSequence(sequence)
            .Setup(x => x.BeginAsync(CancellationToken.None))
            .Returns(Task.CompletedTask);
        writer.InSequence(sequence)
            .Setup(x => x.TryAddAsync(It.IsAny<InboxMessage>(), CancellationToken.None))
            .ReturnsAsync(false);
        transaction.InSequence(sequence)
            .Setup(x => x.RollbackAsync(CancellationToken.None))
            .Returns(Task.CompletedTask);
        var pipeline = CreatePipeline(
            transaction,
            writer,
            handler,
            DateTimeOffset.UtcNow);

        await pipeline.HandleAsync(
            CreateContext(new TestOutboxEvent("duplicate")));

        transaction.Verify(x => x.CommitAsync(It.IsAny<CancellationToken>()), Times.Never);
        handler.VerifyNoOtherCalls();
        transaction.VerifyAll();
        writer.VerifyAll();
    }

    [Fact]
    public async Task HandleAsync_WhenWriterThrows_RollsBackAndPropagatesException()
    {
        var expectedException = new InvalidOperationException("Inbox write failed");
        var transaction = new Mock<IInboundTransaction>(MockBehavior.Strict);
        var writer = new Mock<IInboxWriter>(MockBehavior.Strict);
        var handler = new Mock<IHandlerInvoker>(MockBehavior.Strict);
        var sequence = new MockSequence();

        transaction.InSequence(sequence)
            .Setup(x => x.BeginAsync(CancellationToken.None))
            .Returns(Task.CompletedTask);
        writer.InSequence(sequence)
            .Setup(x => x.TryAddAsync(It.IsAny<InboxMessage>(), CancellationToken.None))
            .ThrowsAsync(expectedException);
        transaction.InSequence(sequence)
            .Setup(x => x.RollbackAsync(CancellationToken.None))
            .Returns(Task.CompletedTask);
        var pipeline = CreatePipeline(
            transaction,
            writer,
            handler,
            DateTimeOffset.UtcNow);

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            pipeline.HandleAsync(
                CreateContext(new TestOutboxEvent("value"))));

        Assert.Same(expectedException, exception);
        handler.VerifyNoOtherCalls();
        transaction.VerifyAll();
        writer.VerifyAll();
    }

    [Fact]
    public async Task HandleAsync_WhenHandlerThrows_RollsBackAndPropagatesException()
    {
        var expectedException = new InvalidOperationException("Handler failed");
        var transaction = new Mock<IInboundTransaction>(MockBehavior.Strict);
        var writer = new Mock<IInboxWriter>(MockBehavior.Strict);
        var handler = new Mock<IHandlerInvoker>(MockBehavior.Strict);
        var sequence = new MockSequence();

        transaction.InSequence(sequence)
            .Setup(x => x.BeginAsync(CancellationToken.None))
            .Returns(Task.CompletedTask);
        writer.InSequence(sequence)
            .Setup(x => x.TryAddAsync(It.IsAny<InboxMessage>(), CancellationToken.None))
            .ReturnsAsync(true);
        handler.InSequence(sequence)
            .Setup(x => x.InvokeAsync(It.IsAny<TestOutboxEvent>(), It.IsAny<MessageMetadata>(), CancellationToken.None))
            .ThrowsAsync(expectedException);
        transaction.InSequence(sequence)
            .Setup(x => x.RollbackAsync(CancellationToken.None))
            .Returns(Task.CompletedTask);
        var pipeline = CreatePipeline(
            transaction,
            writer,
            handler,
            DateTimeOffset.UtcNow);

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            pipeline.HandleAsync(
                CreateContext(new TestOutboxEvent("value"))));

        Assert.Same(expectedException, exception);
        transaction.Verify(x => x.CommitAsync(It.IsAny<CancellationToken>()), Times.Never);
        transaction.VerifyAll();
        writer.VerifyAll();
        handler.VerifyAll();
    }

    [Fact]
    public async Task HandleAsync_WhenCommitThrows_RollsBackAndPropagatesException()
    {
        var expectedException = new InvalidOperationException("Commit failed");
        var transaction = new Mock<IInboundTransaction>(MockBehavior.Strict);
        var writer = new Mock<IInboxWriter>(MockBehavior.Strict);
        var handler = new Mock<IHandlerInvoker>(MockBehavior.Strict);
        var sequence = new MockSequence();

        transaction.InSequence(sequence)
            .Setup(x => x.BeginAsync(CancellationToken.None))
            .Returns(Task.CompletedTask);
        writer.InSequence(sequence)
            .Setup(x => x.TryAddAsync(It.IsAny<InboxMessage>(), CancellationToken.None))
            .ReturnsAsync(true);
        handler.InSequence(sequence)
            .Setup(x => x.InvokeAsync(It.IsAny<TestOutboxEvent>(), It.IsAny<MessageMetadata>(), CancellationToken.None))
            .Returns(Task.CompletedTask);
        transaction.InSequence(sequence)
            .Setup(x => x.CommitAsync(CancellationToken.None))
            .ThrowsAsync(expectedException);
        transaction.InSequence(sequence)
            .Setup(x => x.RollbackAsync(CancellationToken.None))
            .Returns(Task.CompletedTask);
        var pipeline = CreatePipeline(
            transaction,
            writer,
            handler,
            DateTimeOffset.UtcNow);

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            pipeline.HandleAsync(
                CreateContext(new TestOutboxEvent("value"))));

        Assert.Same(expectedException, exception);
        transaction.VerifyAll();
        writer.VerifyAll();
        handler.VerifyAll();
    }

    [Fact]
    public async Task HandleAsync_WhenContextIsNull_DoesNotBeginTransaction()
    {
        var transaction = new Mock<IInboundTransaction>(MockBehavior.Strict);
        var writer = new Mock<IInboxWriter>(MockBehavior.Strict);
        var handler = new Mock<IHandlerInvoker>(MockBehavior.Strict);
        var pipeline = CreatePipeline(
            transaction,
            writer,
            handler,
            DateTimeOffset.UtcNow);

        await Assert.ThrowsAsync<ArgumentNullException>(() =>
            pipeline.HandleAsync(null!));

        transaction.VerifyNoOtherCalls();
        writer.VerifyNoOtherCalls();
        handler.VerifyNoOtherCalls();
    }

    [Fact]
    public void Constructor_WithNullDependency_ThrowsArgumentNullException()
    {
        var transaction = new Mock<IInboundTransaction>().Object;
        var writer = new Mock<IInboxWriter>().Object;
        var next = CreateHandlerPipeline(new Mock<IHandlerInvoker>().Object);
        var timeProvider = new FixedTimeProvider(DateTimeOffset.UtcNow);

        Assert.Throws<ArgumentNullException>(() =>
            new InboxMessagePipeline(null!, writer, transaction, timeProvider));
        Assert.Throws<ArgumentNullException>(() =>
            new InboxMessagePipeline(next, null!, transaction, timeProvider));
        Assert.Throws<ArgumentNullException>(() =>
            new InboxMessagePipeline(next, writer, null!, timeProvider));
        Assert.Throws<ArgumentNullException>(() =>
            new InboxMessagePipeline(next, writer, transaction, null!));
    }

    private static IInboundMessagePipeline CreatePipeline(
        Mock<IInboundTransaction> transaction,
        Mock<IInboxWriter> writer,
        Mock<IHandlerInvoker> handler,
        DateTimeOffset utcNow)
    {
        return new InboxMessagePipeline(
            CreateHandlerPipeline(handler.Object),
            writer.Object,
            transaction.Object,
            new FixedTimeProvider(utcNow));
    }

    private static InboundMessageContext CreateContext(IMessage message)
    {
        return new InboundMessageContext(
            "events/test/subscription/test-service",
            MessageContractResolver.Resolve(message.GetType()).Id,
            message,
            new MessageMetadata(Guid.NewGuid(), DateTimeOffset.UtcNow));
    }

    private static HandlerMessagePipeline CreateHandlerPipeline(IHandlerInvoker handler)
    {
        var catalog = new MessageDispatchCatalog(
        [
            CreateDescriptor<TestOutboxEvent>(handler),
            CreateDescriptor<TestOutboxCommand>(handler)
        ]);

        return new HandlerMessagePipeline(catalog, new ServiceCollection().BuildServiceProvider());
    }

    // Replaces the real handler resolution, so the handler call can take part in MockSequence
    private static MessageDispatchDescriptor CreateDescriptor<TMessage>(IHandlerInvoker handler)
        where TMessage : class, IMessage
    {
        return new MessageDispatchDescriptor(
            typeof(TMessage),
            MessageContractResolver.Resolve(typeof(TMessage)),
            (_, message, metadata, token) => handler.InvokeAsync(message, metadata, token));
    }

    public interface IHandlerInvoker
    {
        Task InvokeAsync(IMessage message, MessageMetadata metadata, CancellationToken token);
    }
}