namespace Hobbyo.Messenger.EntityFrameworkCore;

/// <summary>Startup diagnostics of the EF Core integration (core: <c>MSGxxx</c>, CQRS: <c>CQRSxxx</c>).</summary>
public static class EfDiagnosticCodes
{
    /// <summary>
    /// Warning: a non-local transport is registered while EF Core runs without durable messaging — messages to it are sent from memory after
    /// the commit, so a crash in between loses them.
    /// </summary>
    public const string NonDurableOutbox = "EF001";

    /// <summary>Error: a saga stored as a mapped entity has no concurrency token (<c>HasSagaVersion()</c>).</summary>
    public const string MissingSagaConcurrencyToken = "EF002";
}
