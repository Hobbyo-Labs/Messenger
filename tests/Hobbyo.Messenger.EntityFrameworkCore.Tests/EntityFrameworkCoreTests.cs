using Hobbyo.Messenger.Cqrs.Entities;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.EntityFrameworkCore.Tests;

public class EntityFrameworkCoreTests
{
    [Fact]
    public async Task Aggregate_created_by_static_handler_is_saved_and_its_events_published_after_commit()
    {
        await using var host = await EfTestHost.StartAsync();
        var id = Guid.NewGuid();

        var tracker = await host.TrackAsync(bus => bus.InvokeAsync(new OpenAccount(id, "Tobik")));

        var account = Assert.Single(await host.AccountsAsync());
        Assert.Equal("Tobik", account.Owner);
        Assert.Equal([new AccountOpened(id)], tracker.ProcessedMessages<AccountOpened>());
    }

    [Fact]
    public async Task Instance_handler_loads_aggregate_from_db_and_change_is_saved()
    {
        await using var host = await EfTestHost.StartAsync();
        var id = Guid.NewGuid();
        await host.TrackAsync(bus => bus.InvokeAsync(new OpenAccount(id, "Tobik")));

        var tracker = await host.TrackAsync(bus => bus.InvokeAsync(new Deposit(id, 150)));

        Assert.Equal(150, Assert.Single(await host.AccountsAsync()).Balance);
        Assert.Equal([new Deposited(id, 150)], tracker.ProcessedMessages<Deposited>());
    }

    [Fact]
    public async Task Entity_parameter_is_loaded_from_db()
    {
        await using var host = await EfTestHost.StartAsync();
        var id = Guid.NewGuid();
        await host.TrackAsync(bus => bus.InvokeAsync(new OpenAccount(id, "Tobik")));
        await host.TrackAsync(bus => bus.InvokeAsync(new Deposit(id, 42)));

        var balance = await host.InScopeAsync(sp => sp.GetRequiredService<IMessageBus>().InvokeAsync<decimal>(new GetBalance(id)));

        Assert.Equal(42, balance);
    }

    [Fact]
    public async Task Failure_after_nested_commands_rolls_back_everything_and_publishes_nothing()
    {
        await using var host = await EfTestHost.StartAsync();

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            host.TrackAsync(bus => bus.InvokeAsync(new OpenTwoAccountsThenFail(Guid.NewGuid(), Guid.NewGuid()))));
        await host.Tracker.WaitForIdleAsync();

        Assert.Empty(await host.AccountsAsync());
        Assert.Empty(host.Tracker.Dispatched);
        Assert.Empty(host.Journal.Received);
    }

    [Fact]
    public async Task Events_of_entities_added_directly_to_DbContext_are_collected_from_change_tracker()
    {
        await using var host = await EfTestHost.StartAsync();
        var id = Guid.NewGuid();

        var tracker = await host.TrackAsync(bus => bus.InvokeAsync(new OpenAccountViaDbContext(id)));

        Assert.Single(await host.AccountsAsync());
        Assert.Equal([new AccountOpened(id)], tracker.ProcessedMessages<AccountOpened>());
    }

    [Fact]
    public async Task Entity_access_removes_ef_entity()
    {
        await using var host = await EfTestHost.StartAsync();
        var id = Guid.NewGuid();
        await host.TrackAsync(bus => bus.InvokeAsync(new OpenAccount(id, "Tobik")));

        await host.InScopeAsync<object?>(async sp =>
        {
            var access = sp.GetRequiredService<IEntityAccess>();
            var account = await access.LoadAsync(sp, typeof(Account), typeof(Guid), id, default);
            await access.RemoveAsync(sp, account!, default);
            await sp.GetRequiredService<TestDb>().SaveChangesAsync();
            return null;
        });

        Assert.Empty(await host.AccountsAsync());
    }
}
