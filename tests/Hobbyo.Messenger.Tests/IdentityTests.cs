using System.Runtime.CompilerServices;
using System.Text;
using Hobbyo.Messenger.Handlers;
using Hobbyo.Messenger.Identities;
using Hobbyo.Messenger.Serialization;
using Hobbyo.Messenger.Testing;
using Hobbyo.Messenger.Tests.Identities.Shop;
using Hobbyo.Messenger.Tests.Identities.Shop.Orders;
using Hobbyo.Messenger.Tests.Identities.Shop.Orders.Internal;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.Tests.Identities.Shop
{
    public record OpenShopCommand(string Name);

    public static class ShopHandler
    {
        public static void Handle(OpenShopCommand command) { }
    }
}

namespace Hobbyo.Messenger.Tests.Identities.Shop.Orders
{
    public record CreateOrderCommand(Guid OrderId);

    public record OrderPlacedEvent(Guid OrderId);

    [MessageIdentity("explicit.cancel-order")]
    public record CancelOrderCommand(Guid OrderId);

    [RenamedFrom("orders.legacy-refund")]
    public record RefundIssuedEvent(Guid OrderId);

    public static class CreateOrderHandler
    {
        public static void Handle(CreateOrderCommand command) { }

        public static void Handle(CancelOrderCommand command) { }
    }

    [HandlerIdentity("orders.billing")]
    public static class InvoiceWriter
    {
        public static void Handle(OrderPlacedEvent e) { }

        [HandlerIdentity("orders.refunds-ledger")]
        public static void Handle(RefundIssuedEvent e) { }
    }
}

namespace Hobbyo.Messenger.Tests.Identities.Shop.Orders.Internal
{
    /// <summary>A deeper namespace: still the <c>orders</c> module.</summary>
    public record RecalculateTotalsCommand(Guid OrderId);

    public static class TotalsHandler
    {
        public static void Handle(RecalculateTotalsCommand command) { }
    }
}

// Collide only when a test maps their common namespace.
namespace Hobbyo.Messenger.Tests.IdentityCollisions.Left
{
    public record PingCommand(int N);

    public static class PingHandler
    {
        public static void Handle(PingCommand command) { }

        public static void Handle(Hobbyo.Messenger.Tests.IdentityCollisions.SharedPing ping) { }
    }
}

namespace Hobbyo.Messenger.Tests.IdentityCollisions.Right
{
    public record Ping(int N);

    public static class PingHandler
    {
        public static void Handle(Ping ping) { }

        public static void Handle(Hobbyo.Messenger.Tests.IdentityCollisions.SharedPing ping) { }
    }
}

// Two handlers that both claim the same earlier handler identity (a split class, both [RenamedFrom] the old one).
namespace Hobbyo.Messenger.Tests.IdentityCollisions.Split
{
    public record PostEntry(int Amount);

    [RenamedFrom("split.ledger")]
    public static class DebitLedger
    {
        public static void Handle(PostEntry entry) { }
    }

    [RenamedFrom("split.ledger")]
    public static class CreditLedger
    {
        public static void Handle(PostEntry entry) { }
    }
}

namespace Hobbyo.Messenger.Tests.IdentityCollisions
{
    [MessageIdentity("collisions.shared-ping")]
    public record SharedPing(int N);
}

namespace Hobbyo.Messenger.Tests
{
    public class IdentityTests
    {
        private const string ShopNamespace = "Hobbyo.Messenger.Tests.Identities.Shop";

        private static Task<TestHost> StartShopAsync(Action<Configuration.MessengerOptions>? configure = null) => TestHost.StartAsync(o =>
        {
            o.Discovery.AddHandler(typeof(ShopHandler)).AddHandler(typeof(CreateOrderHandler)).AddHandler(typeof(InvoiceWriter)).AddHandler(typeof(TotalsHandler));
            o.Identities.Namespace(ShopNamespace, "shop");
            o.Identities.Namespace(ShopNamespace + ".Orders", "orders").StripMessageSuffixes("Command", "Query", "Event").StripHandlerSuffixes("Handler");
            configure?.Invoke(o);
        });

        private static string HandlerId(TestHost host, Type messageType) =>
            host.Services.GetRequiredService<IHandlerRegistry>().GetHandlers(messageType).Single().Descriptor.Id;

        private static SerializedEnvelope Stored(string messageType, object payload) => new()
        {
            Id = Guid.NewGuid(), MessageType = messageType, MessageVersion = 1, Mode = DeliveryMode.Publish, CorrelationId = Guid.NewGuid(),
            CreatedAt = DateTimeOffset.UtcNow, ContentType = ContentTypes.Json, Body = Encoding.UTF8.GetBytes(System.Text.Json.JsonSerializer.Serialize(payload)),
        };

        [Theory]
        [InlineData("CreateOrder", "create-order")]
        [InlineData("HTTPRequestSent", "http-request-sent")]
        [InlineData("OrderV2", "order-v2")]
        [InlineData("Order2Placed", "order2-placed")]
        [InlineData("Snake_Case_Name", "snake-case-name")]
        [InlineData("IIntegrationEvent", "i-integration-event")]
        public void Kebab_case(string name, string expected) => Assert.Equal(expected, IdentityConvention.KebabCase(name));

        [Fact]
        public void Suffixes_are_stripped_but_never_the_whole_name()
        {
            string[] suffixes = ["Command", "Query", "Event"];
            Assert.Equal("create-order", IdentityConvention.Name(typeof(CreateOrderCommand), suffixes));
            Assert.Equal("order-placed", IdentityConvention.Name(typeof(OrderPlacedEvent), suffixes));
            Assert.Equal("command", IdentityConvention.Name(typeof(Command), suffixes));
        }

        private sealed record Command;

        [Fact]
        public void No_suffix_is_stripped_unless_opted_in()
        {
            var options = new IdentityOptions();
            Assert.Empty(options.MessageSuffixes);
            Assert.Empty(options.HandlerSuffixes);
            Assert.Empty(options.SagaSuffixes);
            Assert.Equal("create-order-command", IdentityConvention.Name(typeof(CreateOrderCommand), options.MessageSuffixes));

            options.StripMessageSuffixes("Command", "Query").StripMessageSuffixes("Command");
            Assert.Equal(["Command", "Query"], options.MessageSuffixes);
            Assert.Equal("order-placed-event", IdentityConvention.Name(typeof(OrderPlacedEvent), options.MessageSuffixes));
        }

        [Fact]
        public async Task Message_identities_follow_explicit_attribute_then_longest_namespace_then_the_clr_name()
        {
            await using var host = await StartShopAsync();
            var types = host.Services.GetRequiredService<IMessageTypeRegistry>();

            Assert.Equal(new MessageTypeIdentity("orders.create-order", 1), types.GetIdentity(typeof(CreateOrderCommand)));
            Assert.Equal(new MessageTypeIdentity("orders.recalculate-totals", 1), types.GetIdentity(typeof(RecalculateTotalsCommand)));
            Assert.Equal(new MessageTypeIdentity("shop.open-shop", 1), types.GetIdentity(typeof(OpenShopCommand)));
            Assert.Equal(new MessageTypeIdentity("explicit.cancel-order", 1), types.GetIdentity(typeof(CancelOrderCommand)));
            Assert.Equal(typeof(IdentityCollisions.Right.Ping).FullName, types.GetIdentity(typeof(IdentityCollisions.Right.Ping)).Name); // outside every mapped namespace
            Assert.True(types.HasStableIdentity(typeof(CreateOrderCommand)));
            Assert.False(types.HasStableIdentity(typeof(IdentityCollisions.Right.Ping)));
            Assert.True(types.TryResolve(new MessageTypeIdentity("orders.create-order", 1), out var resolved));
            Assert.Equal(typeof(CreateOrderCommand), resolved);
        }

        [Fact]
        public async Task Handler_ids_are_the_handler_identity_and_the_message_identity()
        {
            await using var host = await StartShopAsync();

            Assert.Equal("orders.create-order:orders.create-order", HandlerId(host, typeof(CreateOrderCommand)));
            Assert.Equal("orders.totals:orders.recalculate-totals", HandlerId(host, typeof(RecalculateTotalsCommand)));
            Assert.Equal("shop.shop:shop.open-shop", HandlerId(host, typeof(OpenShopCommand)));
            Assert.Equal("orders.billing:orders.order-placed", HandlerId(host, typeof(OrderPlacedEvent)));   // class attribute
            Assert.Equal("orders.refunds-ledger", HandlerId(host, typeof(RefundIssuedEvent)));               // method attribute
        }

        [Fact]
        public async Task Without_a_namespace_mapping_handler_ids_fall_back_to_clr_names()
        {
            await using var host = await TestHost.StartAsync(o => o.Discovery.AddHandler(typeof(CreateOrderHandler)));

            Assert.Equal($"{typeof(CreateOrderHandler).FullName}:{typeof(CreateOrderCommand).FullName}", HandlerId(host, typeof(CreateOrderCommand)));
        }

        [Fact]
        public async Task Colliding_message_identities_fail_at_startup()
        {
            var ex = await Assert.ThrowsAsync<MessengerConfigurationException>(() => TestHost.StartAsync(o =>
            {
                o.Discovery.AddHandler(typeof(IdentityCollisions.Left.PingHandler));
                o.Discovery.AddHandler(typeof(IdentityCollisions.Right.PingHandler));
                o.Identities.Namespace("Hobbyo.Messenger.Tests.IdentityCollisions", "c").StripMessageSuffixes("Command", "Query", "Event").StripHandlerSuffixes("Handler");
            }));

            Assert.Contains(ex.Errors, e => e.StartsWith(DiagnosticCodes.DuplicateMessageIdentity, StringComparison.Ordinal) && e.Contains("'c.ping@v1'"));
            Assert.Contains(ex.Errors, e => e.StartsWith(DiagnosticCodes.HandlerIdentity, StringComparison.Ordinal) && e.Contains("'c.ping:collisions.shared-ping'"));
        }

        [Fact]
        public async Task Renamed_message_identity_is_read_as_the_current_type()
        {
            await using var host = await StartShopAsync(o => o.Identities.Renamed("orders.order-was-placed", "orders.order-placed"));
            var serializer = host.Services.GetRequiredService<IEnvelopeSerializer>();
            var id = Guid.NewGuid();

            var envelope = serializer.Deserialize(Stored("orders.order-was-placed", new { orderId = id }));

            Assert.Equal(new OrderPlacedEvent(id), envelope.Message);
            Assert.Equal("orders.order-placed", envelope.MessageType);
            // outgoing messages always use the current identity
            Assert.Equal("orders.order-placed", serializer.Serialize(new Envelope(new OrderPlacedEvent(id)) { MessageType = "orders.order-placed" }).MessageType);
        }

        [Fact]
        public async Task Without_the_rename_the_old_identity_is_unknown()
        {
            await using var host = await StartShopAsync();

            Assert.Throws<UnknownMessageTypeException>(() =>
                host.Services.GetRequiredService<IEnvelopeSerializer>().Deserialize(Stored("orders.order-was-placed", new { orderId = Guid.NewGuid() })));
        }

        [Fact]
        public async Task RenamedFrom_attribute_bridges_the_old_message_identity()
        {
            await using var host = await StartShopAsync();
            var id = Guid.NewGuid();

            var envelope = host.Services.GetRequiredService<IEnvelopeSerializer>().Deserialize(Stored("orders.legacy-refund", new { orderId = id }));

            Assert.Equal(new RefundIssuedEvent(id), envelope.Message);
        }

        [Fact]
        public async Task Renamed_handler_and_message_identities_give_the_previous_handler_ids()
        {
            await using var host = await StartShopAsync(o => o.Identities
                .Renamed("orders.order-was-placed", "orders.order-placed")
                .Renamed("orders.invoicing", "orders.billing"));
            var registry = host.Services.GetRequiredService<IHandlerRegistry>();
            var handler = registry.GetHandlers(typeof(OrderPlacedEvent)).Single();

            Assert.Equal(
                ["orders.billing:orders.order-was-placed", "orders.invoicing:orders.order-placed", "orders.invoicing:orders.order-was-placed"],
                handler.Descriptor.PreviousIds.Order(StringComparer.Ordinal));
            Assert.Same(handler, registry.FindById("orders.invoicing:orders.order-was-placed"));
        }

        [Fact]
        public async Task Two_handlers_renamed_from_the_same_identity_fail_at_startup()
        {
            var ex = await Assert.ThrowsAsync<MessengerConfigurationException>(() => TestHost.StartAsync(o =>
            {
                o.Discovery.AddHandler(typeof(IdentityCollisions.Split.DebitLedger)).AddHandler(typeof(IdentityCollisions.Split.CreditLedger));
                o.Identities.Namespace("Hobbyo.Messenger.Tests.IdentityCollisions.Split", "split");
            }));

            var error = Assert.Single(ex.Errors, e => e.StartsWith(DiagnosticCodes.HandlerIdentity, StringComparison.Ordinal));
            Assert.Contains("'split.ledger:split.post-entry'", error);
            Assert.Contains(nameof(IdentityCollisions.Split.DebitLedger), error);
            Assert.Contains(nameof(IdentityCollisions.Split.CreditLedger), error);
        }

        [Fact]
        public void Renames_chain_and_reject_contradictions()
        {
            var options = new Configuration.MessengerOptions();
            options.Identities.Renamed("a", "b").Renamed("b", "c");
            var identities = new MessengerIdentities(options);

            Assert.Equal("c", identities.Current("a"));
            Assert.Equal(["a", "b"], identities.Previous("c").Order(StringComparer.Ordinal));
            Assert.Throws<ArgumentException>(() => options.Identities.Renamed("a", "x"));
            Assert.Throws<ArgumentException>(() => options.Identities.Renamed("x", "x"));
        }
    }

    public class IdentitySnapshotTests : IDisposable
    {
        private readonly string _path = Path.Combine(Path.GetTempPath(), $"identities-{Guid.NewGuid():N}.json");

        public void Dispose() => File.Delete(_path);

        private static Task<TestHost> StartAsync(Action<Configuration.MessengerOptions>? configure = null) => TestHost.StartAsync(o =>
        {
            o.Discovery.AddHandler(typeof(CreateOrderHandler)).AddHandler(typeof(InvoiceWriter));
            o.Identities.Namespace("Hobbyo.Messenger.Tests.Identities.Shop.Orders", "orders").StripMessageSuffixes("Command", "Query", "Event").StripHandlerSuffixes("Handler");
            configure?.Invoke(o);
        });

        [Fact]
        public async Task Snapshot_is_written_on_the_first_run_and_unchanged_identities_pass()
        {
            await using var host = await StartAsync();

            var first = IdentitySnapshot.VerifyFile(host.Services, _path, createIfMissing: true);
            var text = await File.ReadAllTextAsync(_path);
            var second = IdentitySnapshot.VerifyFile(host.Services, _path);

            Assert.True(first.Created);
            Assert.False(second.Created);
            Assert.Empty(second.Added);
            Assert.Equal(text, await File.ReadAllTextAsync(_path));
            Assert.Contains("\"orders.billing:orders.order-placed\"", text);
            Assert.Contains("\"orders.create-order@v1\"", text);
        }

        [Fact]
        public async Task Missing_snapshot_fails_unless_creating_it_is_asked_for()
        {
            await using var host = await StartAsync();

            var ex = Assert.Throws<IdentitySnapshotException>(() => IdentitySnapshot.VerifyFile(host.Services, _path));

            Assert.Contains(IdentitySnapshot.AcceptVariable, ex.Message);
            Assert.False(File.Exists(_path));
        }

        [Fact]
        public async Task Path_mapped_caller_path_finds_the_snapshot_in_the_source_directory()
        {
            await using var host = await StartAsync();
            var sourceFile = SourceFile();
            var fileName = $"identities-{Guid.NewGuid():N}.json";
            var expected = Path.Combine(Path.GetDirectoryName(sourceFile)!, fileName);
            IdentitySnapshot.VerifyFile(host.Services, expected, createIfMissing: true);
            try
            {
                // what [CallerFilePath] reports in a deterministic build with a PathMap (repository root → /_/)
                var mapped = "/_/tests/Hobbyo.Messenger.Tests/" + Path.GetFileName(sourceFile);

                var result = IdentitySnapshot.Verify(host.Services, fileName, callerFilePath: mapped);

                Assert.Equal(Path.GetFullPath(expected), Path.GetFullPath(result.Path));
                Assert.False(result.Created);
                Assert.Throws<IdentitySnapshotException>(() => IdentitySnapshot.Verify(host.Services, fileName, callerFilePath: "/_/nowhere/at-all/X.cs"));
            }
            finally
            {
                File.Delete(expected);
            }
        }

        private static string SourceFile([CallerFilePath] string path = "") => path;

        [Fact]
        public async Task Version_read_by_a_json_upcaster_is_still_in_the_snapshot()
        {
            await using var host = await StartAsync();
            // v1 of member-renamed lost its CLR type; MemberRenamedV1ToV2 (IJsonUpcaster) still reads stored v1 messages
            await File.WriteAllTextAsync(_path, """
                {
                  "messages": { "upcasting.member-renamed@v1": "Hobbyo.Messenger.Tests.MemberRenamedV1" }
                }
                """);

            var result = IdentitySnapshot.VerifyFile(host.Services, _path);

            Assert.Contains("upcasting.member-renamed@v1", await File.ReadAllTextAsync(_path));
            Assert.DoesNotContain("message upcasting.member-renamed@v1", result.Added);
        }

        [Fact]
        public async Task Version_bump_without_an_upcaster_is_not_suggested_as_a_rename_to_itself()
        {
            await using var host = await StartAsync();
            await File.WriteAllTextAsync(_path, $$"""
                {
                  "messages": { "orders.create-order@v0": "{{typeof(CreateOrderCommand).FullName}}" }
                }
                """);

            var ex = Assert.Throws<IdentitySnapshotException>(() => IdentitySnapshot.VerifyFile(host.Services, _path));

            Assert.DoesNotContain("Renamed(\"orders.create-order\", \"orders.create-order\")", ex.Message);
            Assert.Contains("can no longer be read", ex.Message);
        }

        [Fact]
        public async Task Changed_identity_without_a_rename_fails_with_a_suggestion()
        {
            await using var host = await StartAsync();
            var handler = host.Services.GetRequiredService<IHandlerRegistry>().GetHandlers(typeof(OrderPlacedEvent)).Single().Descriptor;
            await File.WriteAllTextAsync(_path, $$"""
                {
                  "handlers": { "orders.invoicing:orders.order-placed": "{{handler.ClrName}}" },
                  "messages": { "orders.make-order@v1": "{{typeof(CreateOrderCommand).FullName}}" }
                }
                """);

            var ex = Assert.Throws<IdentitySnapshotException>(() => IdentitySnapshot.VerifyFile(host.Services, _path));

            Assert.Contains("o.Identities.Renamed(\"orders.invoicing\", \"orders.billing\")", ex.Message);
            Assert.Contains("o.Identities.Renamed(\"orders.make-order\", \"orders.create-order\")", ex.Message);
        }

        [Fact]
        public async Task Declared_rename_passes_and_updates_the_snapshot()
        {
            await using var host = await StartAsync(o => o.Identities.Renamed("orders.invoicing", "orders.billing").Renamed("orders.make-order", "orders.create-order"));
            var handler = host.Services.GetRequiredService<IHandlerRegistry>().GetHandlers(typeof(OrderPlacedEvent)).Single().Descriptor;
            await File.WriteAllTextAsync(_path, $$"""
                {
                  "handlers": { "orders.invoicing:orders.order-placed": "{{handler.ClrName}}" },
                  "messages": { "orders.make-order@v1": "{{typeof(CreateOrderCommand).FullName}}" }
                }
                """);

            var result = IdentitySnapshot.VerifyFile(host.Services, _path);

            Assert.Contains("handler orders.invoicing:orders.order-placed → orders.billing:orders.order-placed", result.Renamed);
            Assert.Contains("message orders.make-order@v1 → orders.create-order@v1", result.Renamed);
            var text = await File.ReadAllTextAsync(_path);
            Assert.DoesNotContain("orders.invoicing", text);
            Assert.Contains("orders.billing:orders.order-placed", text);
        }
    }
}
