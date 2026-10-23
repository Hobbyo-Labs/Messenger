using System.Collections.Concurrent;
using System.Text.Json;
using Hobbyo.Messenger.Cqrs.Sagas;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.Cqrs.Tests;

// --- associations: checkout (parent) + shipment (child) ---

public record CheckoutStarted(Guid CheckoutId, string CampaignCode) : IEvent;
public record PaymentAuthorized(Guid CheckoutId, string PaymentReference) : IEvent;
public record PaymentSettled(string PaymentReference) : IEvent;          // webhook-like: no checkout id
public record CampaignEnded(string CampaignCode) : IEvent;               // matches many checkouts
public record CheckoutNote(Guid CheckoutId, string Text) : IEvent;      // found via the implicit association
public record ShipmentRequested(Guid ShipmentId) : IEvent;
public record ShipmentDelivered(Guid ShipmentId) : IEvent;
public record ShipmentCompleted(Guid ShipmentId) : IEvent;

public sealed class CheckoutSaga : Saga
{
    public Guid Id { get; set; }

    public Guid ShipmentId { get; set; }

    public bool Paid { get; set; }

    public bool CampaignOver { get; set; }

    public bool Shipped { get; set; }

    public int Notes { get; set; }

    public static CheckoutSaga Start(CheckoutStarted e)
    {
        var saga = new CheckoutSaga { Id = e.CheckoutId };
        saga.AssociateWith(nameof(CampaignEnded.CampaignCode), e.CampaignCode);
        return saga;
    }

    public void Handle(PaymentAuthorized e) => AssociateWith(nameof(PaymentSettled.PaymentReference), e.PaymentReference);

    [AssociatedBy(nameof(PaymentSettled.PaymentReference))]
    public void Handle(PaymentSettled e)
    {
        Paid = true;
        ShipmentId = Guid.NewGuid();
        AssociateWith(nameof(ShipmentCompleted.ShipmentId), ShipmentId); // the child saga's id
        Publish(new ShipmentRequested(ShipmentId));
    }

    [AssociatedBy(nameof(CampaignEnded.CampaignCode))]
    public void Handle(CampaignEnded e) => CampaignOver = true;

    [AssociatedBy(nameof(CheckoutNote.CheckoutId))]
    public void Handle(CheckoutNote e) => Notes++;

    [AssociatedBy(nameof(ShipmentCompleted.ShipmentId))]
    public void Handle(ShipmentCompleted e)
    {
        Shipped = true;
        MarkCompleted();
    }
}

public sealed class ShipmentSaga : Saga
{
    public Guid Id { get; set; }

    public static ShipmentSaga Start(ShipmentRequested e) => new() { Id = e.ShipmentId };

    public void Handle(ShipmentDelivered e)
    {
        Publish(new ShipmentCompleted(Id));
        MarkCompleted();
    }
}

// --- saga stack: project (parent) starts a task saga (child) that does not know its parent ---

public record ProjectOpened(Guid ProjectId, bool WithTask) : IEvent;
public record ProjectRenamed(Guid? ProjectId, string Name) : IEvent;   // null id → saga stack
public record StartTask(string Name) : ICommand;
public record PerformTask(string Name) : ICommand;
public record TaskPerformed(string Name) : IEvent;                    // generic, no ids
public record TaskFinished(string Name) : IEvent;                     // generic, no ids

public sealed class ProjectSaga : Saga
{
    public Guid Id { get; set; }

    public string Name { get; set; } = "";

    public string? FinishedTask { get; set; }

    public static ProjectSaga Start(ProjectOpened e)
    {
        var saga = new ProjectSaga { Id = e.ProjectId };
        if (e.WithTask) saga.Send(new StartTask("design"));
        return saga;
    }

    public void Handle(ProjectRenamed e) => Name = e.Name;

    public void Handle(TaskFinished e)
    {
        FinishedTask = e.Name;
        MarkCompleted();
    }
}

public sealed class TaskSaga : Saga
{
    public Guid Id { get; set; }

    public string Name { get; set; } = "";

    // the child generates its own id — the parent cannot associate with it
    public static TaskSaga Start(StartTask command)
    {
        var saga = new TaskSaga { Id = Guid.NewGuid(), Name = command.Name };
        saga.Send(new PerformTask(command.Name));
        return saga;
    }

    public void Handle(TaskPerformed e, SagaAssociationJournal journal)
    {
        journal.Entries.Enqueue($"task {Name}: {nameof(TaskPerformed)}");
        Publish(new TaskFinished(Name));
        MarkCompleted();
    }
}

// --- saga stack: recursion of the same saga type ---

public record ScanFolder(string Path, int Depth) : ICommand;
public record ScanFiles(string Path) : ICommand;
public record FilesScanned(string Path) : IEvent;
public record FolderDone(string Path) : IEvent;

public sealed class FolderSaga : Saga
{
    public Guid Id { get; set; }

    public string Path { get; set; } = "";

    public static FolderSaga Start(ScanFolder command)
    {
        var saga = new FolderSaga { Id = Guid.NewGuid(), Path = command.Path };
        saga.Send(command.Depth > 0 ? new ScanFolder(command.Path + "/sub", command.Depth - 1) : new ScanFiles(command.Path));
        return saga;
    }

    public void Handle(FilesScanned e, SagaAssociationJournal journal)
    {
        journal.Entries.Enqueue($"folder {Path}: {nameof(FilesScanned)}");
        Publish(new FolderDone(Path));
        MarkCompleted();
    }

    public void Handle(FolderDone e, SagaAssociationJournal journal)
    {
        journal.Entries.Enqueue($"folder {Path}: {nameof(FolderDone)}({e.Path})");
        MarkCompleted();
    }
}

[Handler]
public static class SagaStackWorkHandlers
{
    public static TaskPerformed Handle(PerformTask command) => new(command.Name);

    public static FilesScanned Handle(ScanFiles command) => new(command.Path);
}

public sealed class SagaAssociationJournal
{
    public ConcurrentQueue<string> Entries { get; } = new();
}

/// <summary>Simple in-memory saga store keyed by the saga's Guid <c>Id</c>.</summary>
public sealed class InMemorySagas<TSaga> : IEntityLoader<TSaga, Guid>, IEntityStore<TSaga> where TSaga : Saga
{
    private static readonly Func<TSaga, Guid> GetId = saga => (Guid)typeof(TSaga).GetProperty("Id")!.GetValue(saga)!;

    public ConcurrentDictionary<Guid, TSaga> Items { get; } = new();

    public ValueTask<TSaga?> FindAsync(Guid id, CancellationToken cancellationToken) => ValueTask.FromResult(Items.GetValueOrDefault(id));

    public ValueTask AddAsync(TSaga entity, CancellationToken cancellationToken)
    {
        Items[GetId(entity)] = entity;
        return ValueTask.CompletedTask;
    }

    public ValueTask RemoveAsync(TSaga entity, CancellationToken cancellationToken)
    {
        Items.TryRemove(GetId(entity), out _);
        return ValueTask.CompletedTask;
    }
}

public static class SagaAssociationTestDomain
{
    /// <summary>These sagas are discovered in every <see cref="CqrsTestHost"/> — their stores must always be registered.</summary>
    public static void Register(IServiceCollection services)
    {
        services.AddSingleton<SagaAssociationJournal>();
        Add<CheckoutSaga>(services);
        Add<ShipmentSaga>(services);
        Add<ProjectSaga>(services);
        Add<TaskSaga>(services);
        Add<FolderSaga>(services);
    }

    private static void Add<TSaga>(IServiceCollection services) where TSaga : Saga
    {
        services.AddSingleton<InMemorySagas<TSaga>>();
        services.AddSingleton<IEntityLoader<TSaga, Guid>>(sp => sp.GetRequiredService<InMemorySagas<TSaga>>());
        services.AddSingleton<IEntityStore<TSaga>>(sp => sp.GetRequiredService<InMemorySagas<TSaga>>());
    }
}

public class SagaAssociationTests
{
    private static Task<CqrsTestHost> StartAsync() =>
        CqrsTestHost.StartAsync(o => o.Discovery.AddHandler(typeof(SagaStackWorkHandlers)));

    private static Task Publish(CqrsTestHost host, object message, DeliveryOptions? options = null) =>
        host.TrackAsync(bus => bus.PublishAsync(message, options).AsTask());

    private static ConcurrentDictionary<Guid, TSaga> Sagas<TSaga>(CqrsTestHost host) where TSaga : Saga =>
        host.Get<InMemorySagas<TSaga>>().Items;

    private static DeliveryOptions WithStack(params (Type Saga, Guid Id)[] entries) =>
        new DeliveryOptions().WithHeader(SagaStack.HeaderName, JsonSerializer.Serialize(entries.Select(e => $"{e.Saga.FullName}:{e.Id}")));

    [Fact]
    public async Task Explicit_association_finds_the_saga_by_another_key()
    {
        await using var host = await StartAsync();
        var id = Guid.NewGuid();
        await Publish(host, new CheckoutStarted(id, "spring"));
        await Publish(host, new PaymentAuthorized(id, "PAY-1"));

        await Publish(host, new PaymentSettled("PAY-1")); // no checkout id in the message

        Assert.True(Sagas<CheckoutSaga>(host)[id].Paid);
    }

    [Fact]
    public async Task Association_matching_several_sagas_delivers_to_each()
    {
        await using var host = await StartAsync();
        Guid a = Guid.NewGuid(), b = Guid.NewGuid(), other = Guid.NewGuid();
        await Publish(host, new CheckoutStarted(a, "spring"));
        await Publish(host, new CheckoutStarted(b, "spring"));
        await Publish(host, new CheckoutStarted(other, "summer"));

        await Publish(host, new CampaignEnded("spring"));

        var sagas = Sagas<CheckoutSaga>(host);
        Assert.True(sagas[a].CampaignOver);
        Assert.True(sagas[b].CampaignOver);
        Assert.False(sagas[other].CampaignOver);
    }

    [Fact]
    public async Task Start_adds_the_implicit_association_for_keys_used_by_handlers()
    {
        await using var host = await StartAsync();
        var id = Guid.NewGuid();
        await Publish(host, new CheckoutStarted(id, "spring"));

        await Publish(host, new CheckoutNote(id, "hello"));

        Assert.Equal(1, Sagas<CheckoutSaga>(host)[id].Notes);
    }

    [Fact]
    public async Task Parent_saga_finds_completed_child_through_association_and_completion_removes_associations()
    {
        await using var host = await StartAsync();
        var id = Guid.NewGuid();
        await Publish(host, new CheckoutStarted(id, "spring"));
        await Publish(host, new PaymentAuthorized(id, "PAY-2"));
        await Publish(host, new PaymentSettled("PAY-2"));
        var shipmentId = Sagas<CheckoutSaga>(host)[id].ShipmentId;
        Assert.True(Sagas<ShipmentSaga>(host).ContainsKey(shipmentId)); // the child started from the parent's event

        await Publish(host, new ShipmentDelivered(shipmentId));

        Assert.Empty(Sagas<ShipmentSaga>(host));
        Assert.Empty(Sagas<CheckoutSaga>(host)); // the parent got ShipmentCompleted and completed too
        var store = host.Get<InMemorySagaAssociationStore>();
        Assert.Empty(await store.FindAsync(typeof(CheckoutSaga), nameof(PaymentSettled.PaymentReference), "PAY-2", default));
        Assert.Empty(await store.FindAsync(typeof(CheckoutSaga), nameof(CampaignEnded.CampaignCode), "spring", default));

        // a late webhook finds nothing and is dropped without an error
        var tracker = await host.TrackAsync(bus => bus.PublishAsync(new PaymentSettled("PAY-2")).AsTask());
        Assert.Empty(tracker.DeadLettered);
    }

    [Fact]
    public async Task Child_saga_that_does_not_know_its_parent_reaches_it_through_the_saga_stack()
    {
        await using var host = await StartAsync();
        var id = Guid.NewGuid();

        await Publish(host, new ProjectOpened(id, WithTask: true));

        // ProjectSaga → StartTask → TaskSaga (own id) → PerformTask → TaskPerformed (no ids) → TaskSaga completes
        // → TaskFinished (no ids, TaskSaga popped from the stack) → ProjectSaga
        Assert.Equal(["task design: TaskPerformed"], host.Get<SagaAssociationJournal>().Entries);
        Assert.Empty(Sagas<TaskSaga>(host));
        Assert.Empty(Sagas<ProjectSaga>(host)); // completed after TaskFinished
    }

    [Fact]
    public async Task Same_type_recursion_uses_the_innermost_saga_then_the_outer_one()
    {
        await using var host = await StartAsync();

        await host.TrackAsync(bus => bus.SendAsync(new ScanFolder("root", Depth: 1)).AsTask());

        Assert.Equal(["folder root/sub: FilesScanned", "folder root: FolderDone(root/sub)"], host.Get<SagaAssociationJournal>().Entries);
        Assert.Empty(Sagas<FolderSaga>(host));
    }

    [Fact]
    public async Task Message_member_wins_over_the_saga_stack()
    {
        await using var host = await StartAsync();
        Guid id = Guid.NewGuid(), checkout = Guid.NewGuid();
        await Publish(host, new ProjectOpened(id, WithTask: false));
        await Publish(host, new CheckoutStarted(checkout, "spring"));
        await Publish(host, new PaymentAuthorized(checkout, "PAY-3"));

        await Publish(host, new ProjectRenamed(Guid.NewGuid(), "wrong id"), WithStack((typeof(ProjectSaga), id)));   // id → NotFound, no fallback
        await Publish(host, new PaymentSettled("UNKNOWN"), WithStack((typeof(CheckoutSaga), checkout)));           // association → no fallback
        Assert.Equal("", Sagas<ProjectSaga>(host)[id].Name);
        Assert.False(Sagas<CheckoutSaga>(host)[checkout].Paid);

        await Publish(host, new ProjectRenamed(null, "via stack"), WithStack((typeof(ProjectSaga), id)));          // null id → stack
        Assert.Equal("via stack", Sagas<ProjectSaga>(host)[id].Name);

        await Publish(host, new ProjectRenamed(id, "by id"));
        Assert.Equal("by id", Sagas<ProjectSaga>(host)[id].Name);
    }
}
