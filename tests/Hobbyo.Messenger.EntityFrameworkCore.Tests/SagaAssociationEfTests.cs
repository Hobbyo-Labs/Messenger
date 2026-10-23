using Hobbyo.Messenger.Cqrs;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.EntityFrameworkCore.Tests;

public record TransferRequested(Guid TransferId, string BankReference) : IEvent;
public record BankConfirmed(string BankReference) : IEvent;   // e.g. a bank webhook — knows only its own reference
public record TransferAudited(Guid TransferId) : IEvent;

public sealed class TransferSaga : Saga
{
    public Guid Id { get; set; }

    public bool Audited { get; set; }

    public static TransferSaga Start(TransferRequested e)
    {
        var saga = new TransferSaga { Id = e.TransferId };
        saga.AssociateWith(nameof(BankConfirmed.BankReference), e.BankReference);
        return saga;
    }

    public void Handle(TransferAudited e) => Audited = true;

    [AssociatedBy(nameof(BankConfirmed.BankReference))]
    public void Handle(BankConfirmed e) => MarkCompleted();
}

public class SagaAssociationEfTests
{
    private static Task<List<SagaAssociationRow>> RowsAsync(EfTestHost host) =>
        host.InScopeAsync(sp => sp.GetRequiredService<TestDb>().Set<SagaAssociationRow>().AsNoTracking().ToListAsync());

    private static Task<List<TransferSaga>> SagasAsync(EfTestHost host) =>
        host.InScopeAsync(sp => sp.GetRequiredService<TestDb>().Transfers.AsNoTracking().ToListAsync());

    [Fact]
    public async Task Associations_are_saved_with_the_saga_and_removed_on_completion()
    {
        await using var host = await EfTestHost.StartAsync();
        var id = Guid.NewGuid();

        await host.TrackAsync(bus => bus.PublishAsync(new TransferRequested(id, "BANK-7")).AsTask());

        var row = Assert.Single(await RowsAsync(host));
        Assert.Equal((typeof(TransferSaga).FullName, "BankReference", "BANK-7", id.ToString()), (row.SagaType, row.Key, row.Value, row.SagaId));
        Assert.Single(await SagasAsync(host));

        await host.TrackAsync(bus => bus.PublishAsync(new TransferAudited(id)).AsTask()); // by id — associations untouched
        Assert.True(Assert.Single(await SagasAsync(host)).Audited);
        Assert.Single(await RowsAsync(host));

        await host.TrackAsync(bus => bus.PublishAsync(new BankConfirmed("BANK-7")).AsTask());

        Assert.Empty(await SagasAsync(host));
        Assert.Empty(await RowsAsync(host));
    }

    [Fact]
    public async Task Association_rows_are_part_of_the_same_unit_of_work()
    {
        await using var host = await EfTestHost.StartAsync();
        var id = Guid.NewGuid();

        // the saga and its association are only added to the change tracker; a failure before SaveChanges keeps both out
        await host.InScopeAsync<object?>(async sp =>
        {
            var store = sp.GetRequiredService<Cqrs.Sagas.ISagaAssociationStore>();
            Assert.IsType<EfCoreSagaAssociationStore<TestDb>>(store);
            await store.SaveAsync(typeof(TransferSaga), id.ToString(), [new SagaAssociation("BankReference", "X")], [], default);
            Assert.Equal([id.ToString()], await store.FindAsync(typeof(TransferSaga), "BankReference", "X", default)); // visible before save
            return null;
        });

        Assert.Empty(await RowsAsync(host)); // never saved
    }
}
