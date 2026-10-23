using System.Collections.Concurrent;
using Hobbyo.Messenger.Cqrs;
using Hobbyo.Messenger.EntityFrameworkCore.Durable;
using Hobbyo.Messenger.Testing;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Hobbyo.Messenger.EntityFrameworkCore.Tests;

// The saga-stack scenarios of the Cqrs tests, with the EF Core outboxes — the durable one serializes the headers when a message is
// staged, so the stack of a saga's messages must be final at that point (a saga created by Start pushed, a completed one popped).

[MessageIdentity("ef-tests.stack.project-opened")] public record StackProjectOpened(Guid ProjectId) : IEvent;
[MessageIdentity("ef-tests.stack.start-task")] public record StackStartTask(string Name) : ICommand;
[MessageIdentity("ef-tests.stack.perform-task")] public record StackPerformTask(string Name) : ICommand;
[MessageIdentity("ef-tests.stack.task-performed")] public record StackTaskPerformed(string Name) : IEvent;   // no ids → saga stack
[MessageIdentity("ef-tests.stack.task-finished")] public record StackTaskFinished(string Name) : IEvent;     // no ids → saga stack
[MessageIdentity("ef-tests.stack.scan-folder")] public record StackScanFolder(string Path, int Depth) : ICommand;
[MessageIdentity("ef-tests.stack.scan-files")] public record StackScanFiles(string Path) : ICommand;
[MessageIdentity("ef-tests.stack.files-scanned")] public record StackFilesScanned(string Path) : IEvent;
[MessageIdentity("ef-tests.stack.folder-done")] public record StackFolderDone(string Path) : IEvent;

public sealed class StackJournal
{
    public ConcurrentQueue<string> Entries { get; } = new();
}

[JsonSagaStorage]
public sealed class StackProjectSaga : Saga
{
    public Guid Id { get; set; }

    public static StackProjectSaga Start(StackProjectOpened e)
    {
        var saga = new StackProjectSaga { Id = e.ProjectId };
        saga.Send(new StackStartTask("design"));
        return saga;
    }

    public void Handle(StackTaskFinished e, StackJournal journal)
    {
        journal.Entries.Enqueue($"project: {nameof(StackTaskFinished)}({e.Name})");
        MarkCompleted();
    }
}

[JsonSagaStorage]
public sealed class StackTaskSaga : Saga
{
    public Guid Id { get; set; }

    public string Name { get; set; } = "";

    // the child generates its own id — the parent cannot associate with it
    public static StackTaskSaga Start(StackStartTask command)
    {
        var saga = new StackTaskSaga { Id = Guid.NewGuid(), Name = command.Name };
        saga.Send(new StackPerformTask(command.Name));
        return saga;
    }

    public void Handle(StackTaskPerformed e, StackJournal journal)
    {
        journal.Entries.Enqueue($"task {Name}: {nameof(StackTaskPerformed)}");
        Publish(new StackTaskFinished(Name));
        MarkCompleted();
    }
}

[JsonSagaStorage]
public sealed class StackFolderSaga : Saga
{
    public Guid Id { get; set; }

    public string Path { get; set; } = "";

    public static StackFolderSaga Start(StackScanFolder command)
    {
        var saga = new StackFolderSaga { Id = Guid.NewGuid(), Path = command.Path };
        saga.Send(command.Depth > 0 ? new StackScanFolder(command.Path + "/sub", command.Depth - 1) : new StackScanFiles(command.Path));
        return saga;
    }

    public void Handle(StackFilesScanned e, StackJournal journal)
    {
        journal.Entries.Enqueue($"folder {Path}: {nameof(StackFilesScanned)}");
        Publish(new StackFolderDone(Path));
        MarkCompleted();
    }

    public void Handle(StackFolderDone e, StackJournal journal)
    {
        journal.Entries.Enqueue($"folder {Path}: {nameof(StackFolderDone)}({e.Path})");
        MarkCompleted();
    }
}

[NotHandler] // added explicitly by the tests
public static class StackWorkHandlers
{
    public static StackTaskPerformed Handle(StackPerformTask command) => new(command.Name);

    public static StackFilesScanned Handle(StackScanFiles command) => new(command.Path);
}

public sealed class StackDb(DbContextOptions<StackDb> options) : DbContext(options)
{
    public DbSet<TransferSaga> Transfers => Set<TransferSaga>(); // discovered from this assembly too

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.AddMessengerDurableMessaging();
        modelBuilder.AddMessengerSagaAssociations();
        modelBuilder.AddMessengerSagaState();
        modelBuilder.Entity<TransferSaga>().HasSagaVersion();
    }
}

public class SagaStackEfTests
{
    private sealed class StackHost(IHost host, SqliteConnection keeper) : IAsyncDisposable
    {
        public IServiceProvider Services => host.Services;

        public string[] Journal => Services.GetRequiredService<StackJournal>().Entries.ToArray();

        public Task<MessageTracker> TrackAsync(Func<IMessageBus, Task> action) =>
            Services.GetRequiredService<MessageTracker>().TrackAsync(async () =>
            {
                await using var scope = Services.CreateAsyncScope();
                await action(scope.ServiceProvider.GetRequiredService<IMessageBus>());
            });

        public async Task<int> SagaStateRowsAsync()
        {
            await using var scope = Services.CreateAsyncScope();
            var db = scope.ServiceProvider.GetRequiredService<StackDb>();
            await using var command = db.Database.GetDbConnection().CreateCommand();
            command.CommandText = "SELECT COUNT(*) FROM saga_state";
            await db.Database.OpenConnectionAsync();
            return Convert.ToInt32(await command.ExecuteScalarAsync());
        }

        public async ValueTask DisposeAsync()
        {
            await host.StopAsync();
            host.Dispose();
            await keeper.DisposeAsync();
        }
    }

    private static async Task<StackHost> StartAsync(bool durable)
    {
        var connectionString = $"Data Source=ef-stack-{Guid.NewGuid():N};Mode=Memory;Cache=Shared";
        var keeper = new SqliteConnection(connectionString);
        await keeper.OpenAsync();

        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddDbContext<StackDb>(o => o.UseSqlite(connectionString));
        builder.Services.AddSingleton<StackJournal>();
        builder.Services
            .AddMessenger(o => o.Discovery.ClearConventions().AddHandler(typeof(StackWorkHandlers)))
            .AddEntityFrameworkCore<StackDb>(o =>
            {
                if (durable) o.UseDurableMessaging(d => d.PollingInterval = TimeSpan.FromMilliseconds(100));
            })
            .AddCqrs(o => o.SagaStorage.UseEntityStore())
            .AddTracking();

        var host = builder.Build();
        await using (var scope = host.Services.CreateAsyncScope())
            await scope.ServiceProvider.GetRequiredService<StackDb>().Database.EnsureCreatedAsync();

        await host.StartAsync();
        return new StackHost(host, keeper);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Child_saga_that_does_not_know_its_parent_reaches_it_through_the_saga_stack(bool durable)
    {
        await using var host = await StartAsync(durable);

        await host.TrackAsync(bus => bus.PublishAsync(new StackProjectOpened(Guid.NewGuid())).AsTask());

        // ProjectSaga.Start → StartTask (ProjectSaga pushed) → TaskSaga.Start → PerformTask (TaskSaga pushed) → TaskPerformed (no ids)
        // → TaskSaga completes → TaskFinished (TaskSaga popped) → ProjectSaga
        Assert.Equal(["task design: StackTaskPerformed", "project: StackTaskFinished(design)"], host.Journal);
        Assert.Equal(0, await host.SagaStateRowsAsync());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Same_type_recursion_uses_the_innermost_saga_then_the_outer_one(bool durable)
    {
        await using var host = await StartAsync(durable);

        await host.TrackAsync(bus => bus.SendAsync(new StackScanFolder("root", Depth: 1)).AsTask());

        Assert.Equal(["folder root/sub: StackFilesScanned", "folder root: StackFolderDone(root/sub)"], host.Journal);
        Assert.Equal(0, await host.SagaStateRowsAsync());
    }
}
