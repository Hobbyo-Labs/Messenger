using Hobbyo.Messenger.Transports;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Hobbyo.Messenger.EntityFrameworkCore;

/// <summary>
/// EF001 at startup: EF Core runs without <see cref="EfCoreMessengerOptions.UseDurableMessaging"/> while a non-local transport (e.g. NATS) is
/// registered. Messages to it then leave from the in-memory outbox after the commit — a crash between the commit and the send loses them
/// (a dual write). Checked when the host starts: transports may depend on the handler registry, so not during handler validation.
/// </summary>
internal sealed class NonDurableOutboxCheck<TDbContext>(IEnumerable<ITransport> transports, ILogger<NonDurableOutboxCheck<TDbContext>> logger)
    : IHostedService where TDbContext : DbContext
{
    public Task StartAsync(CancellationToken cancellationToken)
    {
        var remote = transports.Select(t => t.Scheme).Where(s => !s.Equals("local", StringComparison.OrdinalIgnoreCase))
            .Distinct(StringComparer.OrdinalIgnoreCase).Order(StringComparer.Ordinal).ToArray();
        if (remote.Length > 0)
            logger.LogWarning(
                "Messenger: {Code}: transport(s) {Schemes} registered, but AddEntityFrameworkCore<{DbContext}>() runs without UseDurableMessaging(): " +
                "messages to them are sent from memory after the commit, so a crash in between loses them. Call o.UseDurableMessaging() " +
                "(and modelBuilder.AddMessengerDurableMessaging()) to write them in the same transaction.",
                EfDiagnosticCodes.NonDurableOutbox, string.Join(", ", remote), typeof(TDbContext).Name);
        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
