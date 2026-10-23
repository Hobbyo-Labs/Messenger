using Hobbyo.Messenger.Cqrs.Entities;

namespace Hobbyo.Messenger.Cqrs.Tests;

public class CqrsValidationTests
{
    public record Archive(Guid EventId) : ICommand;
    public record Untargeted(string Name) : ICommand;
    public record Lookup(Guid TicketId) : IQuery<string>;

    public sealed class Ticket
    {
        public Guid Id { get; init; }
    }

    public static class ArchiveHandlerA
    {
        public static void Handle(Archive command) { }
    }

    public static class ArchiveHandlerB
    {
        public static void Handle(Archive command) { }
    }

    public static class UntargetedHandler
    {
        public static void Handle(Untargeted command, [Entity] Event @event) { }
    }

    public static class TicketHandler
    {
        public static string Handle(Lookup query, [Entity] Ticket ticket) => "";
    }

    public static class WrongQueryResultHandler
    {
        public static int Handle(Lookup query) => 0;
    }

    public sealed class Poll : Aggregate<Poll>
    {
        public void HandleVote(Archive command) { }
    }

    private static async Task<MessengerConfigurationException> StartFailsAsync(Action<Configuration.MessengerOptions>? messenger = null, Action<CqrsOptions>? cqrs = null)
    {
        var ex = await Assert.ThrowsAsync<MessengerConfigurationException>(() => CqrsTestHost.StartAsync(messenger, cqrs));
        return ex;
    }

    [Fact]
    public async Task Command_with_two_handlers_fails()
    {
        var ex = await StartFailsAsync(o => o.Discovery.AddHandler(typeof(ArchiveHandlerA)).AddHandler(typeof(ArchiveHandlerB)));

        Assert.StartsWith(CqrsDiagnosticCodes.SingleHandler, Assert.Single(ex.Errors));
    }

    [Fact]
    public async Task Misnamed_aggregate_method_fails()
    {
        var ex = await StartFailsAsync(cqrs: o => o.Aggregates(t => t == typeof(Poll)));

        var error = Assert.Single(ex.Errors);
        Assert.StartsWith(CqrsDiagnosticCodes.SuspiciousAggregateMethod, error);
        Assert.Contains("HandleVote", error);
    }

    [Fact]
    public async Task Entity_without_id_member_on_message_fails()
    {
        var ex = await StartFailsAsync(o => o.Discovery.AddHandler(typeof(UntargetedHandler)));

        Assert.StartsWith(CqrsDiagnosticCodes.MissingEntityId, Assert.Single(ex.Errors));
    }

    [Fact]
    public async Task Entity_without_registered_loader_fails()
    {
        var ex = await StartFailsAsync(o => o.Discovery.AddHandler(typeof(TicketHandler)));

        var error = Assert.Single(ex.Errors);
        Assert.StartsWith(CqrsDiagnosticCodes.MissingLoader, error);
        Assert.Contains("IEntityLoader<Ticket, Guid>", error);
    }

    [Fact]
    public async Task Query_handler_with_incompatible_result_fails()
    {
        var ex = await StartFailsAsync(o => o.Discovery.AddHandler(typeof(WrongQueryResultHandler)));

        Assert.StartsWith(CqrsDiagnosticCodes.QueryResult, Assert.Single(ex.Errors));
    }
}
