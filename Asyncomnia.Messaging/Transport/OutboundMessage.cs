namespace Asyncomnia.Messaging.Transport;

// Serialized message ready to send: transports route it by the contract identifier
// and never need the CLR type, so outbox rows are sent exactly as they were stored.
public sealed record OutboundMessage(string ContractType, ReadOnlyMemory<byte> Body, MessageMetadata Metadata);