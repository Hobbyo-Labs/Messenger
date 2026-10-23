using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using Testcontainers.PostgreSql;

namespace Hobbyo.Messenger.EntityFrameworkCore.Durable.Tests;

/// <summary>SQLite in-memory with a shared cache: every DbContext has its own connection, the keeper keeps the database alive.</summary>
public sealed class SqliteDurableMessagingTests : DurableMessagingTests, IAsyncLifetime
{
    private readonly List<SqliteConnection> _keepers = [];

    protected override int Parallelism => 1;

    protected override async Task<Action<DbContextOptionsBuilder>> NewDatabaseAsync()
    {
        var connectionString = $"Data Source=durable-{Guid.NewGuid():N};Mode=Memory;Cache=Shared";
        var keeper = new SqliteConnection(connectionString);
        await keeper.OpenAsync();
        _keepers.Add(keeper);
        return o => o.UseSqlite(connectionString);
    }

    public Task InitializeAsync() => Task.CompletedTask;

    public async Task DisposeAsync()
    {
        foreach (var keeper in _keepers) await keeper.DisposeAsync();
    }
}

/// <summary>One PostgreSQL container for the whole collection; every test gets its own database, dropped (with its pool) when the test ends.</summary>
public sealed class PostgresContainer : IAsyncLifetime
{
    private readonly PostgreSqlContainer _container = new PostgreSqlBuilder("postgres:17-alpine").Build();

    public string ConnectionString(string database) =>
        new NpgsqlConnectionStringBuilder(_container.GetConnectionString()) { Database = database }.ConnectionString;

    /// <summary>Closes the pooled connections of a test's database and drops it — idle pools of finished tests would exhaust the server's clients.</summary>
    public async Task DropAsync(string connectionString)
    {
        await using (var connection = new NpgsqlConnection(connectionString))
            NpgsqlConnection.ClearPool(connection);

        var database = new NpgsqlConnectionStringBuilder(connectionString).Database;
        await using var admin = new NpgsqlConnection(_container.GetConnectionString());
        await admin.OpenAsync();
        await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS \"{database}\" WITH (FORCE)", admin);
        await drop.ExecuteNonQueryAsync();
        NpgsqlConnection.ClearPool(admin);
    }

    public Task InitializeAsync() => _container.StartAsync();

    public Task DisposeAsync() => _container.DisposeAsync().AsTask();
}

[CollectionDefinition(nameof(PostgresCollection))]
public sealed class PostgresCollection : ICollectionFixture<PostgresContainer>;

[Collection(nameof(PostgresCollection))]
public sealed class PostgresDurableMessagingTests(PostgresContainer postgres) : DurableMessagingTests, IAsyncLifetime
{
    private readonly List<string> _databases = [];

    protected override int Parallelism => 4;

    protected override Task<Action<DbContextOptionsBuilder>> NewDatabaseAsync()
    {
        var connectionString = postgres.ConnectionString($"durable_{Guid.NewGuid():N}");
        _databases.Add(connectionString);
        return Task.FromResult<Action<DbContextOptionsBuilder>>(o => o.UseNpgsql(connectionString));
    }

    public Task InitializeAsync() => Task.CompletedTask;

    public async Task DisposeAsync()
    {
        foreach (var database in _databases) await postgres.DropAsync(database);
    }
}
