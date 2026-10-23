namespace Shop.Contracts;

/// <summary>
/// Marks a message that crosses service boundaries. Every service routes these to NATS; everything else stays local.
/// Each one has an explicit <c>[MessageIdentity]</c> — it is the subject (<c>hobbyo.{identity}</c>) and the serialized type name,
/// so renaming the C# type never breaks the other service.
/// </summary>
public interface IIntegrationMessage;
