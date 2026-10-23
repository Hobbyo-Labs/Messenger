using Hobbyo.Messenger.Cqrs;
using Hobbyo.Messenger.Cqrs.Entities;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.EntityFrameworkCore.Tests;

// No Handle methods on purpose: the aggregate is discovered by every host scanning this assembly,
// and EfTestHost's DbContext does not know it. These tests exercise EF mapping and event collection directly.

public abstract record ShelfEvent;
public sealed record ShelfBuilt(Guid ShelfId, string Label) : ShelfEvent;
public sealed record BookShelved(Guid ShelfId, string Title) : ShelfEvent;

public sealed class Shelf : Aggregate<Guid, ShelfEvent>
{
    private Shelf() { }

    public string Label { get; private set; } = "";

    public List<string> Books { get; private set; } = [];

    public static Shelf Build(Guid id, string label)
    {
        var shelf = new Shelf();
        shelf.Record(new ShelfBuilt(id, label));
        return shelf;
    }

    public void Shelve(string title)
    {
        if (Books.Contains(title)) throw new InvalidOperationException($"'{title}' is already on the shelf.");
        Record(new BookShelved(Id, title));
    }

    protected override void Apply(ShelfEvent @event)
    {
        switch (@event)
        {
            case ShelfBuilt built:
                Id = built.ShelfId;
                Label = built.Label;
                break;
            case BookShelved shelved:
                Books.Add(shelved.Title);
                break;
        }
    }
}

public sealed class ShelfDb(DbContextOptions<ShelfDb> options) : DbContext(options)
{
    public DbSet<Shelf> Shelves => Set<Shelf>();
}

public sealed class AggregateBaseEfTests : IAsyncLifetime
{
    private readonly string _connectionString = $"Data Source=aggregate-base-{Guid.NewGuid():N};Mode=Memory;Cache=Shared";
    private SqliteConnection _keeper = null!;
    private ServiceProvider _services = null!;

    public async Task InitializeAsync()
    {
        _keeper = new SqliteConnection(_connectionString);
        await _keeper.OpenAsync();

        var services = new ServiceCollection();
        services.AddDbContext<ShelfDb>(o => o.UseSqlite(_connectionString));
        services.AddScoped<EntityTracker>();
        services.AddSingleton(new CqrsOptions());
        _services = services.BuildServiceProvider();

        await using var scope = _services.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<ShelfDb>().Database.EnsureCreatedAsync();
    }

    public async Task DisposeAsync()
    {
        await _services.DisposeAsync();
        await _keeper.DisposeAsync();
    }

    [Fact]
    public void Pending_events_are_not_mapped()
    {
        using var scope = _services.CreateScope();
        var entity = scope.ServiceProvider.GetRequiredService<ShelfDb>().Model.FindEntityType(typeof(Shelf))!;

        Assert.Equal(nameof(Shelf.Id), Assert.Single(entity.FindPrimaryKey()!.Properties).Name);
        Assert.Null(entity.FindProperty(nameof(Shelf.PendingEvents)));
        Assert.Null(entity.FindNavigation(nameof(Shelf.PendingEvents)));
    }

    [Fact]
    public async Task Aggregate_is_saved_loaded_by_id_and_changed_through_events()
    {
        var id = Guid.NewGuid();
        await using (var scope = _services.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<ShelfDb>();
            db.Shelves.Add(Shelf.Build(id, "Fantasy"));
            await db.SaveChangesAsync();
        }

        await using (var scope = _services.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<ShelfDb>();
            var shelf = (await db.Shelves.FindAsync(id))!;
            Assert.Equal("Fantasy", shelf.Label);
            Assert.Empty(shelf.PendingEvents); // materialization does not record events

            shelf.Shelve("Dune");
            await db.SaveChangesAsync();
        }

        await using (var scope = _services.CreateAsyncScope())
        {
            var shelf = await scope.ServiceProvider.GetRequiredService<ShelfDb>().Shelves.AsNoTracking().SingleAsync(s => s.Id == id);
            Assert.Equal(["Dune"], shelf.Books);
        }
    }

    [Fact]
    public async Task Change_tracker_collector_collects_recorded_events_exactly_once()
    {
        await using var scope = _services.CreateAsyncScope();
        var sp = scope.ServiceProvider;
        var id = Guid.NewGuid();
        var shelf = Shelf.Build(id, "Sci-fi");
        sp.GetRequiredService<ShelfDb>().Shelves.Add(shelf);
        sp.GetRequiredService<EntityTracker>().Track(shelf); // tracked by both the ChangeTracker and the messenger
        shelf.Shelve("Foundation");

        var collector = new ChangeTrackerDomainEventCollector<ShelfDb>(sp, sp.GetRequiredService<EntityTracker>(), sp.GetRequiredService<CqrsOptions>());

        Assert.Equal<object>([new ShelfBuilt(id, "Sci-fi"), new BookShelved(id, "Foundation")], collector.Collect());
        Assert.Empty(collector.Collect());
    }
}
