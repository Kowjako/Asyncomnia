namespace Asyncomnia.Messaging.Tests.Reliability.TestDoubles;

[MessageContract("reliability", "test-outbox-event")]
internal sealed record TestOutboxEvent(string Value) : IEvent;

internal abstract record TestBaseEvent : IEvent;

[MessageContract("reliability", "test-derived-event")]
internal sealed record TestDerivedEvent(string Value) : TestBaseEvent;

[MessageContract("reliability", "test-outbox-command")]
internal sealed record TestOutboxCommand(string Value) : ICommand;
