using Hobbyo.Messenger.Nats.Tests.Renames;
using NATS.Client.JetStream;

namespace Hobbyo.Messenger.Nats.Tests.Renames
{
    [MessageIdentity("test.rename-ping")]
    public record RenamePing(int Number, bool FailFirstAttempt = false);

    public sealed class RenamePingFailure() : Exception("the first attempt fails");

    /// <summary>Its identity comes from the namespace mapping of the host: <c>{prefix}.renamable-ping</c>.</summary>
    public static class RenamablePingHandler
    {
        public const string Failed = "failed";

        public static void Handle(RenamePing message, Envelope envelope, Journal journal)
        {
            if (message.FailFirstAttempt && journal.For(Failed).All(e => e.Id != envelope.Id))
            {
                journal.Add(Failed, envelope);
                throw new RenamePingFailure();
            }

            journal.Add(nameof(RenamablePingHandler), envelope);
        }
    }

    /// <summary>The same message before and after a rename of its identity (an older producer still publishes the old one).</summary>
    [MessageIdentity("test.old-name")]
    public record OldNameEvent(Guid Id);

    [MessageIdentity("test.new-name")]
    public record NewNameEvent(Guid Id);

    public static class NewNameEventHandler
    {
        public static void Handle(NewNameEvent message, Envelope envelope, Journal journal) => journal.Add(nameof(NewNameEventHandler), envelope);
    }
}

namespace Hobbyo.Messenger.Nats.Tests
{
    [Collection(NatsCollection.Name)]
    public class NatsRenameTests(NatsFixture nats)
    {
        private const string Namespace = "Hobbyo.Messenger.Nats.Tests.Renames";

        private static Action<Configuration.MessengerOptions> Consumer(string prefix, string? renamedFrom = null, TimeSpan? retryDelay = null) => o =>
        {
            o.Discovery.AddHandler(typeof(RenamablePingHandler));
            o.Routing.Route<RenamePing>(NatsUri.Default);
            o.Identities.Namespace(Namespace, prefix).StripMessageSuffixes("Command", "Query", "Event").StripHandlerSuffixes("Handler");
            if (renamedFrom is not null) o.Identities.Renamed($"{renamedFrom}.renamable-ping", $"{prefix}.renamable-ping");
            o.ErrorHandling.On<RenamePingFailure>().RetryWithCooldown(retryDelay ?? TimeSpan.FromMilliseconds(50)).ThenDeadLetter();
        };

        private static int[] Numbers(Journal journal) =>
            journal.For(nameof(RenamablePingHandler)).Select(e => ((RenamePing)e.Message).Number).Order().ToArray();

        private async Task<string[]> ConsumerNamesAsync(TestScope scope)
        {
            var (connection, js) = await nats.ConnectAsync();
            await using var _ = connection;
            var names = new List<string>();
            await foreach (var name in js.ListConsumerNamesAsync(scope.Stream)) names.Add(name);
            return [.. names];
        }

        private async Task ProduceAsync(TestScope scope, params int[] numbers)
        {
            await using var producer = await NatsTestHost.StartAsync(nats, scope, o => o.Routing.Route<RenamePing>(NatsUri.Default));
            foreach (var number in numbers) await producer.SendAsync(new RenamePing(number));
        }

        [Fact]
        public async Task Takeover_of_a_New_consumer_that_never_acknowledged_does_not_replay_the_history()
        {
            var scope = TestScope.Create();
            await ProduceAsync(scope, 1, 2, 3); // history from before the handler existed
            Action<NatsMessengerOptions> startAtNew = n => n.Consumers.StartAt = NatsConsumerStart.New;

            // deployment 1: "only what is published from now on" — nothing arrives before the rename, so the consumer never acknowledges
            await using (var before = await NatsTestHost.StartAsync(nats, scope, Consumer("old"), startAtNew))
            {
                await Task.Delay(300);
                Assert.Empty(Numbers(before.Get<Journal>()));
            }

            await using var after = await NatsTestHost.StartAsync(nats, scope, Consumer("new", renamedFrom: "old"), startAtNew);
            await after.SendAsync(new RenamePing(4));

            var journal = after.Get<Journal>();
            await journal.WaitForAsync(j => Numbers(j).Length >= 1);
            await Task.Delay(500); // a replay of 1..3 would arrive now
            Assert.Equal([4], Numbers(journal));
        }

        [Fact]
        public async Task Takeover_keeps_a_message_the_old_consumer_was_still_retrying()
        {
            var scope = TestScope.Create();

            // deployment 1: message 1 waits out a long Nak delay, 2 and 3 are acknowledged — the ack floor stays before 1
            await using (var before = await NatsTestHost.StartAsync(nats, scope, Consumer("old", retryDelay: TimeSpan.FromMinutes(10))))
            {
                await before.SendAsync(new RenamePing(1, FailFirstAttempt: true));
                await before.SendAsync(new RenamePing(2));
                await before.SendAsync(new RenamePing(3));
                var journal = before.Get<Journal>();
                await journal.WaitForAsync(j => Numbers(j).Length == 2 && j.For(RenamablePingHandler.Failed).Any());
            }

            // deployment 2: 1 must not be lost; 2 and 3 lie between the floor and the last delivered message and come again (documented —
            // a handler covered by the inbox would skip them)
            await using var after = await NatsTestHost.StartAsync(nats, scope, Consumer("new", renamedFrom: "old"));
            var replayed = after.Get<Journal>();
            await replayed.WaitForAsync(j => Numbers(j).Contains(1));
            await replayed.WaitForAsync(j => Numbers(j).Length >= 3);
            Assert.Equal([1, 2, 3], Numbers(replayed));
        }

        [Fact]
        public async Task Instances_starting_together_take_over_the_old_consumer_once()
        {
            var scope = TestScope.Create();
            await using (var before = await NatsTestHost.StartAsync(nats, scope, Consumer("old")))
            {
                await before.SendAsync(new RenamePing(1));
                await before.Get<Journal>().WaitForAsync(j => Numbers(j).Length == 1);
            }

            await ProduceAsync(scope, 2);

            // a rolling deploy starts several replicas of the renamed service at once
            var starts = Enumerable.Range(0, 6)
                .Select(_ => Task.Run(() => NatsTestHost.StartAsync(nats, scope, Consumer("new", renamedFrom: "old"))))
                .ToArray();
            await Task.WhenAll(starts).ContinueWith(_ => { }, TaskScheduler.Default);
            var hosts = starts.Where(t => t.IsCompletedSuccessfully).Select(t => t.Result).ToArray();
            try
            {
                Assert.All(starts, t => Assert.Null(t.Exception));
                await Task.WhenAll(hosts.Select(h => h.Get<Journal>().WaitForAsync(_ => hosts.Sum(x => Numbers(x.Get<Journal>()).Length) >= 1)));
                await Task.Delay(500);
                Assert.Equal([2], hosts.SelectMany(h => Numbers(h.Get<Journal>())).ToArray()); // once, and no replay of 1
                Assert.Equal([NatsNaming.ConsumerName("service", "new.renamable-ping:test.rename-ping")], await ConsumerNamesAsync(scope));
            }
            finally
            {
                foreach (var host in hosts) await host.DisposeAsync();
            }
        }

        [Fact]
        public async Task Consuming_service_without_a_service_name_fails_at_startup()
        {
            var scope = TestScope.Create();
            var ex = await Assert.ThrowsAsync<MessengerConfigurationException>(() =>
                NatsTestHost.StartAsync(nats, scope, Consumer("old"), n => n.ServiceName = null));
            Assert.StartsWith(NatsDiagnosticCodes.MissingServiceName, Assert.Single(ex.Errors));

            // a pure producer does not need one
            await using var producer = await NatsTestHost.StartAsync(nats, scope, o => o.Routing.Route<RenamePing>(NatsUri.Default),
                n => n.ServiceName = null);
            await producer.SendAsync(new RenamePing(1));
        }

        [Fact]
        public async Task Renamed_handler_takes_over_the_old_consumer_without_replaying_the_stream()
        {
            var scope = TestScope.Create();
            var oldConsumer = NatsNaming.ConsumerName("service", "old.renamable-ping:test.rename-ping");
            var newConsumer = NatsNaming.ConsumerName("service", "new.renamable-ping:test.rename-ping");

            // deployment 1: the handler's identity is old.renamable-ping
            await using (var before = await NatsTestHost.StartAsync(nats, scope, Consumer("old")))
            {
                Assert.Equal(oldConsumer, Assert.Single(before.Get<NatsTransport>().Bindings).ConsumerName);
                for (var i = 1; i <= 3; i++) await before.SendAsync(new RenamePing(i));
                await before.Get<Journal>().WaitForAsync(j => j.For(nameof(RenamablePingHandler)).Count() == 3);
            }

            // while no consumer runs, two more arrive
            await using (var producer = await NatsTestHost.StartAsync(nats, scope, o => o.Routing.Route<RenamePing>(NatsUri.Default)))
            {
                await producer.SendAsync(new RenamePing(4));
                await producer.SendAsync(new RenamePing(5));
            }

            // deployment 2: the handler is renamed — the new consumer continues where the old one stopped
            await using var after = await NatsTestHost.StartAsync(nats, scope, Consumer("new", renamedFrom: "old"));
            Assert.Equal(newConsumer, Assert.Single(after.Get<NatsTransport>().Bindings).ConsumerName);

            var journal = after.Get<Journal>();
            await journal.WaitForAsync(j => j.For(nameof(RenamablePingHandler)).Count() >= 2);
            await Task.Delay(500); // a replay of 1..3 would arrive now
            Assert.Equal([4, 5], journal.For(nameof(RenamablePingHandler)).Select(e => ((RenamePing)e.Message).Number).Order());

            var (connection, js) = await nats.ConnectAsync();
            await using (connection)
            {
                var names = new List<string>();
                await foreach (var name in js.ListConsumerNamesAsync(scope.Stream)) names.Add(name);
                Assert.Equal([newConsumer], names); // the old consumer is gone
            }
        }

        [Fact]
        public async Task Restarted_renamed_consumer_keeps_its_position()
        {
            var scope = TestScope.Create();
            await using (var before = await NatsTestHost.StartAsync(nats, scope, Consumer("old")))
            {
                await before.SendAsync(new RenamePing(1));
                await before.Get<Journal>().WaitForAsync(j => j.For(nameof(RenamablePingHandler)).Any());
            }

            await using (var after = await NatsTestHost.StartAsync(nats, scope, Consumer("new", renamedFrom: "old")))
            {
                await after.SendAsync(new RenamePing(2));
                await after.Get<Journal>().WaitForAsync(j => j.For(nameof(RenamablePingHandler)).Any());
            }

            // the takeover start position must survive a restart (an existing consumer's deliver policy cannot be updated)
            await using var restarted = await NatsTestHost.StartAsync(nats, scope, Consumer("new", renamedFrom: "old"));
            await restarted.SendAsync(new RenamePing(3));
            var journal = restarted.Get<Journal>();
            await journal.WaitForAsync(j => j.For(nameof(RenamablePingHandler)).Any());
            await Task.Delay(300);
            Assert.Equal([3], journal.For(nameof(RenamablePingHandler)).Select(e => ((RenamePing)e.Message).Number));
        }

        [Fact]
        public async Task Message_published_under_its_old_identity_reaches_the_handler_of_the_renamed_message()
        {
            var scope = TestScope.Create();
            await using var consumer = await NatsTestHost.StartAsync(nats, scope, o =>
            {
                o.Discovery.AddHandler(typeof(NewNameEventHandler));
                o.Identities.Renamed("test.old-name", "test.new-name");
            }, n => n.Listen<NewNameEvent>());

            // an older producer still publishes the old identity (to the old subject)
            await using var producer = await NatsTestHost.StartAsync(nats, scope, o => o.Routing.Route<OldNameEvent>(NatsUri.Default), ownsStream: false);
            var id = Guid.NewGuid();
            await producer.PublishAsync(new OldNameEvent(id));

            var journal = consumer.Get<Journal>();
            await journal.WaitForAsync(j => j.For(nameof(NewNameEventHandler)).Any());
            var received = Assert.Single(journal.For(nameof(NewNameEventHandler)));
            Assert.Equal(new NewNameEvent(id), received.Message);
            Assert.Equal("test.new-name", received.MessageType);
        }
    }
}
