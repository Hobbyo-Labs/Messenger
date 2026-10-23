using Hobbyo.Messenger.Cqrs;
using Hobbyo.Messenger.Testing;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Hobbyo.Messenger.EntityFrameworkCore.Tests;

/// <summary>
/// SQLite in-memory with a shared cache: every DbContext has its own connection (real transactions),
/// the database lives as long as the "keeper" connection is open.
/// </summary>
public sealed class EfTestHost : IAsyncDisposable
{
    private readonly IHost _host;
    private readonly SqliteConnection _keeper;

    private EfTestHost(IHost host, SqliteConnection keeper)
    {
        _host = host;
        _keeper = keeper;
    }

    public IServiceProvider Services => _host.Services;

    public MessageTracker Tracker => Services.GetRequiredService<MessageTracker>();

    public Journal Journal => Services.GetRequiredService<Journal>();

    /// <param name="cqrs">Extra Cqrs configuration; sagas default to the entity store (<c>DbSet</c>) here.</param>
    public static async Task<EfTestHost> StartAsync(Action<CqrsOptions>? cqrs = null, Action<Hobbyo.Messenger.Configuration.MessengerOptions>? messenger = null)
    {
        var connectionString = $"Data Source=ef-tests-{Guid.NewGuid():N};Mode=Memory;Cache=Shared";
        var keeper = new SqliteConnection(connectionString);
        await keeper.OpenAsync();

        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddDbContext<TestDb>(o => o.UseSqlite(connectionString));
        builder.Services.AddSingleton<Journal>();
        builder.Services.AddSingleton<StackJournal>(); // the saga-stack test sagas (SagaStackEfTests) are discovered here too
        builder.Services
            .AddMessenger(o =>
            {
                o.Discovery.IncludeAssemblyOf<EfTestHost>();
                messenger?.Invoke(o);
            })
            .AddEntityFrameworkCore<TestDb>()
            .AddCqrs(o =>
            {
                o.Aggregates(t => t == typeof(Account));
                o.SagaStorage.UseEntityStore();
                cqrs?.Invoke(o);
            })
            .AddTracking();

        var host = builder.Build();
        await using (var scope = host.Services.CreateAsyncScope())
            await scope.ServiceProvider.GetRequiredService<TestDb>().Database.EnsureCreatedAsync();

        await host.StartAsync();
        return new EfTestHost(host, keeper);
    }

    public async Task<T> InScopeAsync<T>(Func<IServiceProvider, Task<T>> action)
    {
        await using var scope = Services.CreateAsyncScope();
        return await action(scope.ServiceProvider);
    }

    public Task<MessageTracker> TrackAsync(Func<IMessageBus, Task> action) =>
        Tracker.TrackAsync(() => InScopeAsync<object?>(async sp =>
        {
            await action(sp.GetRequiredService<IMessageBus>());
            return null;
        }));

    public Task<List<Account>> AccountsAsync() =>
        InScopeAsync(sp => sp.GetRequiredService<TestDb>().Accounts.AsNoTracking().ToListAsync());

    public async ValueTask DisposeAsync()
    {
        await _host.StopAsync();
        _host.Dispose();
        await _keeper.DisposeAsync();
    }
}
