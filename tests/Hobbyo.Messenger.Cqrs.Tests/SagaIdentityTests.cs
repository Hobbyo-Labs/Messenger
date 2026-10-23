using Hobbyo.Messenger.Cqrs.Sagas;
using Hobbyo.Messenger.Cqrs.Tests.Renames;
using Hobbyo.Messenger.Handlers;
using Hobbyo.Messenger.Scheduling;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.Cqrs.Tests.Renames
{
    public record OpenTab(Guid TabId);

    public record AddToTab(Guid TabId, int Amount);

    public record CloseTab(Guid TabId);

    /// <summary>No id member: found through the causal saga stack.</summary>
    public record SettleTab(string Note);

    [JsonSagaStorage]
    public sealed class TabSaga : Hobbyo.Messenger.Cqrs.Saga
    {
        public const string CloseKey = "close";

        public Guid Id { get; set; }

        public int Total { get; set; }

        public string? Note { get; set; }

        public static TabSaga Start(OpenTab message) => new() { Id = message.TabId };

        public void Handle(AddToTab message)
        {
            Total += message.Amount;
            Schedule(new CloseTab(Id), TimeSpan.FromHours(1), key: CloseKey);
        }

        public void Handle(SettleTab message) => Note = message.Note;

        public void Handle(CloseTab message) => MarkCompleted();
    }
}

// Sagas whose conventional identities collide — only when a test maps their common namespace.
namespace Hobbyo.Messenger.CqrsIdentityCollisions.Bar
{
    public record PourDrink(Guid DuplicateId);

    public sealed class DuplicateSaga : Hobbyo.Messenger.Cqrs.Saga
    {
        public Guid Id { get; set; }

        public static DuplicateSaga Start(PourDrink message) => new() { Id = message.DuplicateId };
    }
}

namespace Hobbyo.Messenger.CqrsIdentityCollisions.Kitchen
{
    public record CookMeal(Guid DuplicateId);

    public sealed class DuplicateSaga : Hobbyo.Messenger.Cqrs.Saga
    {
        public Guid Id { get; set; }

        public static DuplicateSaga Start(CookMeal message) => new() { Id = message.DuplicateId };
    }
}

// Two sagas that both take over one earlier identity — only when a test also renames that identity to CreditSaga's.
namespace Hobbyo.Messenger.CqrsIdentityCollisions.Split
{
    public record PostDebit(Guid DebitId);

    public record PostCredit(Guid CreditId);

    [RenamedFrom("split.ledger-saga")]
    public sealed class DebitSaga : Hobbyo.Messenger.Cqrs.Saga
    {
        public Guid Id { get; set; }

        public static DebitSaga Start(PostDebit message) => new() { Id = message.DebitId };
    }

    public sealed class CreditSaga : Hobbyo.Messenger.Cqrs.Saga
    {
        public Guid Id { get; set; }

        public static CreditSaga Start(PostCredit message) => new() { Id = message.CreditId };
    }
}

namespace Hobbyo.Messenger.Cqrs.Tests
{
    public class SagaIdentityTests
    {
        private const string Namespace = "Hobbyo.Messenger.Cqrs.Tests.Renames";
        private const string Current = "tabs.tab-saga";
        private const string Old = "tabs.old-tab";

        private static Task<CqrsTestHost> StartAsync(bool renamed) =>
            CqrsTestHost.StartAsync(
                o =>
                {
                    o.Identities.Namespace(Namespace, "tabs");
                    if (renamed) o.Identities.Renamed(Old, Current);
                },
                cqrs: o => o.SagaStorage.For<TabSaga>().UseJsonStore());

        private static SagaStoreDescriptor OldStore => SagaStoreDescriptor.Json() with { SagaName = Old };

        private static Task SeedOldAsync(CqrsTestHost host, Guid id, int total) =>
            host.InScopeAsync(sp => sp.GetRequiredService<SagaStoreProvider>().Create(sp, OldStore)
                .InsertAsync(new TabSaga { Id = id, Total = total }, id.ToString(), 3, default).AsTask());

        private static InMemorySagaStateTable Table(CqrsTestHost host) => host.Get<InMemorySagaStateTable>();

        [Fact]
        public async Task Saga_identity_comes_from_the_convention_and_keys_the_store_and_the_handler_ids()
        {
            await using var host = await StartAsync(renamed: false);
            var id = Guid.NewGuid();

            await host.TrackAsync(bus => bus.SendAsync(new OpenTab(id)).AsTask());

            Assert.Equal(Current, host.Get<SagaIdentities>().Of(typeof(TabSaga)));
            Assert.Equal(1, Table(host).Count(typeof(TabSaga), sagaName: Current));
            var handler = host.Get<IHandlerRegistry>().GetHandlers(typeof(AddToTab)).Single();
            Assert.Equal("tabs.tab-saga:tabs.add-to-tab", handler.Descriptor.Id);
        }

        [Fact]
        public async Task Renamed_saga_is_loaded_from_its_old_key_and_saved_under_the_new_one()
        {
            await using var host = await StartAsync(renamed: true);
            var id = Guid.NewGuid();
            await SeedOldAsync(host, id, total: 10);

            await host.TrackAsync(bus => bus.SendAsync(new AddToTab(id, 5)).AsTask());

            Assert.Equal(0, Table(host).Count(typeof(TabSaga), sagaName: Old));
            Assert.Equal(1, Table(host).Count(typeof(TabSaga), sagaName: Current));
            var stored = await host.InScopeAsync(sp => sp.GetRequiredService<SagaStoreProvider>().Create(sp, SagaStoreDescriptor.Json())
                .LoadAsync(typeof(TabSaga), id.ToString(), default).AsTask());
            Assert.Equal(15, ((TabSaga)stored!.Saga).Total);
            Assert.Equal(4, stored.Version); // the version is carried over
        }

        [Fact]
        public async Task Without_the_rename_the_old_saga_is_not_found()
        {
            await using var host = await StartAsync(renamed: false);
            var id = Guid.NewGuid();
            await SeedOldAsync(host, id, total: 10);

            await host.TrackAsync(bus => bus.SendAsync(new AddToTab(id, 5)).AsTask());

            Assert.Equal(1, Table(host).Count(typeof(TabSaga), sagaName: Old));
            Assert.Equal(0, Table(host).Count(typeof(TabSaga), sagaName: Current));
        }

        [Fact]
        public async Task Renamed_saga_replaces_a_timer_scheduled_under_its_old_key()
        {
            await using var host = await StartAsync(renamed: true);
            var id = Guid.NewGuid();
            await SeedOldAsync(host, id, total: 0);
            await host.TrackAsync(bus => bus.ScheduleAsync(new CloseTab(id), DateTimeOffset.UtcNow.AddHours(1), SagaScheduleKeys.For(Old, id.ToString(), TabSaga.CloseKey)).AsTask());
            var scheduler = (InMemoryMessageScheduler)host.Get<IMessageScheduler>();
            Assert.Equal(1, scheduler.Count);

            await host.TrackAsync(bus => bus.SendAsync(new AddToTab(id, 1)).AsTask());

            Assert.Equal(1, scheduler.Count); // the old timer was cancelled, only the new one waits
            Assert.Contains(host.Tracker.Scheduled, e => e.ScheduleKey == host.Get<SagaIdentities>().ScheduleKey<TabSaga>(id, TabSaga.CloseKey));
        }

        [Fact]
        public async Task Saga_stack_entry_with_the_old_identity_finds_the_renamed_saga()
        {
            await using var host = await StartAsync(renamed: true);
            var id = Guid.NewGuid();
            await SeedOldAsync(host, id, total: 0);

            await host.TrackAsync(bus => bus.SendAsync(new SettleTab("paid"),
                new DeliveryOptions().WithHeader(SagaStack.HeaderName, $"[\"{Old}:{id}\"]")).AsTask());

            var stored = await host.InScopeAsync(sp => sp.GetRequiredService<SagaStoreProvider>().Create(sp, SagaStoreDescriptor.Json())
                .LoadAsync(typeof(TabSaga), id.ToString(), default).AsTask());
            Assert.Equal("paid", ((TabSaga)stored!.Saga).Note);
        }

        [Fact]
        public async Task Bulk_rename_migration_moves_every_saga_to_the_new_key()
        {
            await using var host = await StartAsync(renamed: true);
            for (var i = 0; i < 5; i++)
                await SeedOldAsync(host, Guid.NewGuid(), total: i);

            var moved = await host.Get<ISagaMigrator>().MigrateRenamedAsync<TabSaga>(batchSize: 2);

            Assert.Equal(5, moved);
            Assert.Equal(0, Table(host).Count(typeof(TabSaga), sagaName: Old));
            Assert.Equal(5, Table(host).Count(typeof(TabSaga), sagaName: Current));
        }

        [Fact]
        public async Task Colliding_saga_identities_fail_at_startup()
        {
            var error = await Assert.ThrowsAsync<MessengerConfigurationException>(() =>
                CqrsTestHost.StartAsync(o => o.Identities.Namespace("Hobbyo.Messenger.CqrsIdentityCollisions", "dup")));

            Assert.Contains(error.Errors, e => e.StartsWith(SagaDiagnosticCodes.SagaIdentity, StringComparison.Ordinal) && e.Contains("'dup.duplicate-saga'"));
        }

        [Fact]
        public async Task Two_sagas_renamed_from_the_same_identity_fail_at_startup()
        {
            var error = await Assert.ThrowsAsync<MessengerConfigurationException>(() => CqrsTestHost.StartAsync(o => o.Identities
                .Namespace("Hobbyo.Messenger.CqrsIdentityCollisions.Split", "split")
                .Renamed("split.ledger-saga", "split.credit-saga")));

            Assert.Contains(error.Errors, e => e.StartsWith(SagaDiagnosticCodes.SagaIdentity, StringComparison.Ordinal) &&
                                               e.Contains("'split.ledger-saga'") && e.Contains("DebitSaga") && e.Contains("CreditSaga"));
        }

        [Fact]
        public async Task Repeated_start_after_a_rename_does_not_create_a_second_instance()
        {
            await using var host = await StartAsync(renamed: true);
            var id = Guid.NewGuid();
            await SeedOldAsync(host, id, total: 10); // started before the rename, not touched since

            // e.g. the Start message redelivered (or sent again with the same deterministic id) after the deploy
            await Assert.ThrowsAsync<SagaConcurrencyException>(() => host.InScopeAsync(sp => sp.GetRequiredService<SagaStoreProvider>()
                .Create(sp, typeof(TabSaga)).InsertAsync(new TabSaga { Id = id }, id.ToString(), 1, default).AsTask()));

            Assert.Equal(1, Table(host).Count(typeof(TabSaga), sagaName: Old));
            Assert.Equal(0, Table(host).Count(typeof(TabSaga), sagaName: Current));
        }

        [Fact]
        public void Schedule_keys_stay_distinct_when_the_saga_id_or_the_key_contains_a_colon()
        {
            Assert.NotEqual(SagaScheduleKeys.For("tabs.tab-saga", "a:b", "c"), SagaScheduleKeys.For("tabs.tab-saga", "a", "b:c"));
            Assert.NotEqual(SagaScheduleKeys.For("tabs.tab-saga", "a%3Ab", "c"), SagaScheduleKeys.For("tabs.tab-saga", "a:b", "c"));
            var id = Guid.NewGuid().ToString();
            Assert.Equal($"saga:tabs.tab-saga:{id}:close", SagaScheduleKeys.For("tabs.tab-saga", id, "close")); // ids without ':' or '%' unchanged
        }

        /// <summary>
        /// The durable identities of this test assembly (messages, handlers, sagas) are kept in <c>identities.json</c> next to this file:
        /// a refactoring that changes one without <c>o.Identities.Renamed(...)</c> fails here.
        /// </summary>
        [Fact]
        public async Task Durable_identities_match_the_snapshot()
        {
            await using var host = await CqrsTestHost.StartAsync(
                o => o.Identities.Namespace("Hobbyo.Messenger.Cqrs.Tests", "cqrs").Namespace(Namespace, "tabs"),
                cqrs: o => o.SagaStorage.For<TabSaga>().UseJsonStore());

            var result = Testing.IdentitySnapshot.Verify(host.Services);

            Assert.Empty(result.Renamed);
        }

        [Fact]
        public async Task Explicit_saga_identity_wins_over_the_convention()
        {
            await using var host = await CqrsTestHost.StartAsync(o => o.Identities.Namespace(Namespace, "tabs"));
            var identities = host.Get<SagaIdentities>();

            Assert.Equal("explicit.named-saga", identities.Of(typeof(NamedSaga)));
            Assert.Equal(Identities.IdentityOrigin.Explicit, identities.Identity(typeof(NamedSaga)).Origin);
            Assert.Equal(Identities.IdentityOrigin.Fallback, identities.Identity(typeof(OrderSaga)).Origin);
        }
    }

    public record NameSomething(Guid NamedId);

    [SagaIdentity("explicit.named-saga")]
    public sealed class NamedSaga : Hobbyo.Messenger.Cqrs.Saga
    {
        public Guid Id { get; set; }

        public static NamedSaga Start(NameSomething message) => new() { Id = message.NamedId };
    }
}
