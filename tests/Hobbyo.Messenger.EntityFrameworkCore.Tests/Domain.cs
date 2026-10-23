using System.Collections.Concurrent;
using Hobbyo.Messenger.Cqrs;
using Microsoft.EntityFrameworkCore;

namespace Hobbyo.Messenger.EntityFrameworkCore.Tests;

public abstract class Entity : IHasDomainEvents
{
    private readonly List<object> _events = [];

    protected void Record(object @event) => _events.Add(@event);

    public IReadOnlyCollection<object> DequeueDomainEvents()
    {
        var events = _events.ToArray();
        _events.Clear();
        return events;
    }
}

public record OpenAccount(Guid AccountId, string Owner) : ICommand;
public record Deposit(Guid AccountId, decimal Amount) : ICommand;
public record GetBalance(Guid AccountId) : IQuery<decimal>;
public record OpenTwoAccountsThenFail(Guid First, Guid Second) : ICommand;
public record OpenAccountViaDbContext(Guid AccountId) : ICommand;

public record AccountOpened(Guid AccountId) : IEvent;
public record Deposited(Guid AccountId, decimal Amount) : IEvent;

public sealed class Account : Entity
{
    public Guid Id { get; private set; }

    public string Owner { get; private set; } = "";

    public decimal Balance { get; private set; }

    public static Account Handle(OpenAccount command)
    {
        var account = new Account { Id = command.AccountId, Owner = command.Owner };
        account.Record(new AccountOpened(command.AccountId));
        return account;
    }

    public void Handle(Deposit command)
    {
        Balance += command.Amount;
        Record(new Deposited(Id, command.Amount));
    }

    /// <summary>Created outside the messenger — the events must be found via the ChangeTracker.</summary>
    public static Account Create(Guid id)
    {
        var account = new Account { Id = id, Owner = "direct" };
        account.Record(new AccountOpened(id));
        return account;
    }
}

public sealed class TestDb(DbContextOptions<TestDb> options) : DbContext(options)
{
    public DbSet<Account> Accounts => Set<Account>();

    public DbSet<TransferSaga> Transfers => Set<TransferSaga>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.AddMessengerSagaAssociations();
        modelBuilder.AddMessengerSagaState();                    // generic JSON table "saga_state"
        modelBuilder.AddMessengerSagaState("order_saga_state");  // a custom JSON table
        modelBuilder.Entity<TransferSaga>().HasSagaVersion();
    }
}

public sealed class Journal
{
    public ConcurrentQueue<object> Received { get; } = new();
}

[Handler]
public static class AccountHandlers
{
    public static decimal Handle(GetBalance query, [Entity] Account account) => account.Balance;

    public static async Task Handle(OpenTwoAccountsThenFail command, IMessageContext context)
    {
        await context.InvokeAsync(new OpenAccount(command.First, "a"));
        await context.InvokeAsync(new OpenAccount(command.Second, "b"));
        throw new InvalidOperationException("boom");
    }

    public static void Handle(OpenAccountViaDbContext command, TestDb db) => db.Accounts.Add(Account.Create(command.AccountId));

    public static void Handle(AccountOpened e, Journal journal) => journal.Received.Enqueue(e);

    public static void Handle(Deposited e, Journal journal) => journal.Received.Enqueue(e);
}
