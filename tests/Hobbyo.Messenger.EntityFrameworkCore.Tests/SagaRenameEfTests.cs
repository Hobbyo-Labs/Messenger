using Hobbyo.Messenger.Cqrs.Sagas;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.EntityFrameworkCore.Tests;

/// <summary>A saga renamed with <c>o.Identities.Renamed(old, new)</c>: rows stored under the old saga identity are still reached.</summary>
public class SagaRenameEfTests
{
    private const string OldRefund = "legacy.refund";
    private const string OldTransfer = "legacy.transfer";

    [Fact]
    public async Task Json_state_under_the_old_identity_moves_to_the_new_one_in_the_same_SaveChanges()
    {
        await using var host = await EfTestHost.StartAsync(
            cqrs: o => o.SagaStorage.For<RefundSaga>().UseJsonStore(),
            messenger: o => o.Identities.Renamed(OldRefund, typeof(RefundSaga).FullName!));
        var current = host.Services.GetRequiredService<SagaIdentities>().Of(typeof(RefundSaga));
        var id = Guid.NewGuid();
        var state = $$"""{"$version":2,"Id":"{{id}}","AmountInCents":100}""";
        var now = DateTimeOffset.UtcNow;
        await host.InScopeAsync(sp => sp.GetRequiredService<TestDb>().Database.ExecuteSqlAsync(
            $"INSERT INTO saga_state (SagaType, Id, State, Version, CreatedAt, UpdatedAt) VALUES ({OldRefund}, {id.ToString()}, {state}, {5L}, {now}, {now})"));

        await host.InScopeAsync(async sp =>
        {
            var store = sp.GetRequiredService<SagaStoreProvider>().Create(sp, typeof(RefundSaga));
            var loaded = await store.LoadAsync(typeof(RefundSaga), id.ToString(), default);
            Assert.NotNull(loaded);
            var saga = (RefundSaga)loaded.Saga;
            saga.AmountInCents += 1;
            await store.UpdateAsync(saga, id.ToString(), loaded.Version, default);
            return await sp.GetRequiredService<TestDb>().SaveChangesAsync();
        });

        var rows = await host.InScopeAsync(sp => sp.GetRequiredService<TestDb>().Database
            .SqlQuery<string>($"SELECT SagaType AS Value FROM saga_state WHERE Id = {id.ToString()}").ToListAsync());
        Assert.Equal([current], rows);
    }

    [Fact]
    public async Task Association_under_the_old_identity_finds_the_saga_and_is_removed_on_completion()
    {
        await using var host = await EfTestHost.StartAsync(messenger: o => o.Identities.Renamed(OldTransfer, typeof(TransferSaga).FullName!));
        var id = Guid.NewGuid();
        await host.InScopeAsync(async sp =>
        {
            var db = sp.GetRequiredService<TestDb>();
            db.Transfers.Add(new TransferSaga { Id = id });
            db.Set<SagaAssociationRow>().Add(new SagaAssociationRow { SagaType = OldTransfer, Key = "BankReference", Value = "BANK-9", SagaId = id.ToString() });
            return await db.SaveChangesAsync();
        });

        await host.TrackAsync(bus => bus.PublishAsync(new BankConfirmed("BANK-9")).AsTask());

        Assert.Empty(await host.InScopeAsync(sp => sp.GetRequiredService<TestDb>().Transfers.AsNoTracking().ToListAsync()));
        Assert.Empty(await host.InScopeAsync(sp => sp.GetRequiredService<TestDb>().Set<SagaAssociationRow>().AsNoTracking().ToListAsync()));
    }
}
