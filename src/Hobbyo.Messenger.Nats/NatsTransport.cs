using System.Collections.Concurrent;
using Hobbyo.Messenger.Configuration;
using Hobbyo.Messenger.Delivery;
using Hobbyo.Messenger.ErrorHandling;
using Hobbyo.Messenger.Handlers;
using Hobbyo.Messenger.Ordering;
using Hobbyo.Messenger.Serialization;
using Hobbyo.Messenger.Transports;
using Microsoft.Extensions.Logging;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;

namespace Hobbyo.Messenger.Nats;

/// <summary>
/// NATS JetStream transport (<c>nats://</c>).
/// <list type="bullet">
/// <item><b>Send</b>: publishes the serialized envelope and waits for the PubAck — a caller (the outbox) treats the message as handed over
/// only once JetStream stored it. <c>Nats-Msg-Id</c> = envelope id, so a repeated publish is dropped as a duplicate.</item>
/// <item><b>Receive</b>: one durable pull consumer per local handler of a message that goes through NATS (each event subscriber gets its own
/// copy; instances of the same service share the consumer). The envelope goes through <see cref="IEnvelopeReceiver"/> (new scope,
/// error policy, dead letters) and is acknowledged afterwards — i.e. after the handler's transaction committed:
/// success → Ack, retry → Nak with the delay, dead letter → Term, discard → Ack. A message of another type on the same (explicit) subject is
/// acknowledged without running the handler.</item>
/// <item><b>Unreadable messages</b> (unknown type or format, a broken upcaster, corrupt payload, missing metadata) follow the error rules
/// (<c>o.ErrorHandling.Decide</c>: Nak with the delay) and finally go to <see cref="IDeadLetterQueue"/> with the raw body and headers
/// (<see cref="UnreadableMessage"/>) before the Term. A message newer than this deployment knows is never dead-lettered
/// (Nak with <see cref="NatsMessengerOptions.TooNewMessageRetryDelay"/>).</item>
/// <item><b>Ordering by key</b> (<see cref="OrderedByAttribute"/>): an ordered message is published to <c>{subject}.p{n}</c>, n = stable hash of the key
/// modulo <c>o.Ordering.Partitions</c>. Each handler gets one consumer per partition with <c>MaxAckPending = 1</c> and a single worker; a retry
/// is waited out in place (with progress heartbeats) instead of a Nak, so later messages of the partition stay behind it.</item>
/// <item><b>Renames</b> (<c>o.Identities.Renamed</c>): a consumer whose handler was renamed takes over the old consumer — it is created to start
/// where the old consumer stopped (see <c>TakeOver</c>: no replay of the stream; tolerant of instances taking over concurrently), then the old consumer is deleted; a consumer of a renamed
/// message also listens on the old subject (producers that still publish it).</item>
/// </list>
/// </summary>
public sealed class NatsTransport(
    NatsMessengerOptions options,
    MessengerOptions messenger,
    IHandlerRegistry registry,
    IEnvelopeSerializer serializer,
    IEnvelopeReceiver receiver,
    IOrderingKeyResolver ordering,
    IMessageTypeRegistry types,
    IServiceProvider services,
    IDeadLetterQueue deadLetters,
    TimeProvider time,
    ILogger<NatsTransport> logger) : ITransport, IAsyncDisposable
{
    /// <summary>
    /// Upper bounds of the metadata an unreadable message's dead letter takes from raw headers (any producer can write them): durable
    /// dead-letter stores keep these in length-limited columns, and a dead letter that cannot be stored is redelivered forever. Longer values
    /// are cut; the full value stays in the dead letter's headers.
    /// </summary>
    internal const int MaxUnreadableMessageTypeLength = 256;

    /// <inheritdoc cref="MaxUnreadableMessageTypeLength"/>
    internal const int MaxUnreadableContentTypeLength = 100;

    /// <summary>Redelivery delay of an unreadable message whose dead letter could not be stored.</summary>
    private static readonly TimeSpan DeadLetterFailureDelay = TimeSpan.FromSeconds(5);

    private readonly ConcurrentDictionary<(string Consumer, ulong Sequence), int> _attempts = new();
    private readonly List<Task> _workers = [];
    private INatsConnection? _connection;
    private bool _ownsConnection;
    private NatsJSContext? _js;
    private CancellationTokenSource? _stopping;

    public string Scheme => NatsUri.Scheme;

    public TransportCapabilities Capabilities =>
        TransportCapabilities.Durable | TransportCapabilities.NativeDeduplication | TransportCapabilities.Acknowledgements | TransportCapabilities.OrderedPartitions;

    /// <summary>The consumers this instance runs (available after start) — for diagnostics and tests.</summary>
    public IReadOnlyList<NatsConsumerBinding> Bindings { get; private set; } = [];

    public async ValueTask SendAsync(Envelope envelope, CancellationToken cancellationToken)
    {
        var js = await JetStreamAsync(cancellationToken);
        var subject = NatsNaming.Subject(envelope.Message.GetType(), envelope.Destination, options.SubjectPrefix, types);
        if (ordering.IsOrdered(envelope.Message.GetType()))
            subject = NatsNaming.PartitionSubject(subject,
                OrderingPartitioner.Partition(envelope.OrderingKey ?? envelope.Id.ToString(), messenger.Ordering.Partitions));
        var serialized = serializer.Serialize(envelope);

        PubAckResponse ack;
        try
        {
            ack = await js.PublishAsync(subject, serialized.Body, NatsRawSerializer<byte[]>.Default,
                headers: NatsEnvelopeMapper.ToHeaders(serialized), cancellationToken: cancellationToken);
        }
        catch (NatsJSPublishNoResponseException ex)
        {
            throw new MessengerException($"No JetStream stream captures subject '{subject}' (message {envelope}). Configure it with n.Stream(...).", ex);
        }

        if (ack.Duplicate)
        {
            // already stored (e.g. the outbox retried after a lost PubAck) — handed over, nothing to do
            logger.LogDebug("JetStream dropped {Envelope} on {Subject} as a duplicate", envelope, subject);
            return;
        }

        ack.EnsureSuccess();
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        ValidateRoutes();
        var js = await JetStreamAsync(cancellationToken);
        await ProvisionStreamsAsync(js, cancellationToken);

        Bindings = await CreateConsumersAsync(js, cancellationToken);

        _stopping = new CancellationTokenSource();
        foreach (var binding in Bindings)
        {
            var workers = binding.Partition is null ? Math.Max(1, binding.Options.MaxParallelism) : 1;
            for (var i = 0; i < workers; i++)
                _workers.Add(Task.Run(() => WorkAsync(binding, _stopping.Token), CancellationToken.None));
        }

        logger.LogInformation("NATS transport started: {Consumers} consumer(s) on {Url}", Bindings.Count, options.Url);
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        if (_stopping is null) return;

        await _stopping.CancelAsync();
        await Task.WhenAll(_workers).WaitAsync(cancellationToken).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        _workers.Clear();
    }

    public async ValueTask DisposeAsync()
    {
        _stopping?.Dispose();
        if (_ownsConnection && _connection is not null)
            await _connection.DisposeAsync();
    }

    private async ValueTask<NatsJSContext> JetStreamAsync(CancellationToken cancellationToken)
    {
        if (_js is not null) return _js;

        if (options.Connection is not null)
        {
            _connection = options.Connection(services);
        }
        else
        {
            var opts = NatsOpts.Default with { Url = options.Url, Name = options.ServiceName ?? System.Reflection.Assembly.GetEntryAssembly()?.GetName().Name ?? "hobbyo-messenger" };
            if (options.ConfigureConnection is not null) opts = options.ConfigureConnection(opts);
            _connection = new NatsConnection(opts);
            _ownsConnection = true;
        }

        await _connection.ConnectAsync();
        cancellationToken.ThrowIfCancellationRequested();
        return _js = new NatsJSContext(_connection);
    }

    /// <summary>
    /// Explicit subjects travel as URI hosts, which are lower-cased — <c>nats://Legacy.Orders</c> would silently become <c>legacy.orders</c>,
    /// a different subject (NATS subjects are case-sensitive).
    /// </summary>
    private void ValidateRoutes()
    {
        var errors = messenger.Routing.Rules
            .Select(r => r.Destination)
            .Where(d => string.Equals(d.Scheme, NatsUri.Scheme, StringComparison.OrdinalIgnoreCase) && NatsUri.WrittenHost(d) is { } written &&
                        !string.Equals(written, d.Host, StringComparison.Ordinal))
            .Select(d => $"{NatsDiagnosticCodes.InvalidSubject}: route to '{d.OriginalString}': subject '{NatsUri.WrittenHost(d)}' is lower-cased to " +
                         $"'{d.Host}' by the URI, and NATS subjects are case-sensitive. Use a lower-case subject.")
            .Distinct()
            .ToList();
        if (errors.Count > 0) throw new MessengerConfigurationException(errors);
    }

    private async Task ProvisionStreamsAsync(NatsJSContext js, CancellationToken cancellationToken)
    {
        foreach (var stream in options.Streams)
        {
            if (options.StreamProvisioning == NatsStreamProvisioning.VerifyOnly)
            {
                try
                {
                    await js.GetStreamAsync(stream.Name, cancellationToken: cancellationToken);
                }
                catch (NatsJSApiException ex) when (ex.Error.Code == 404)
                {
                    throw new MessengerConfigurationException([$"{NatsDiagnosticCodes.MissingStream}: JetStream stream '{stream.Name}' does not exist (provisioning is VerifyOnly)."]);
                }

                continue;
            }

            await js.CreateOrUpdateStreamAsync(new StreamConfig(stream.Name, stream.Subjects.ToArray())
            {
                MaxAge = stream.MaxAge ?? TimeSpan.Zero,
                MaxBytes = stream.MaxBytes ?? -1,
                NumReplicas = stream.Replicas,
                DuplicateWindow = stream.DuplicateWindow,
                Storage = stream.InMemory ? StreamConfigStorage.Memory : StreamConfigStorage.File,
            }, cancellationToken);
        }
    }

    /// <summary>Handlers of messages routed to NATS (or listened to via <see cref="NatsMessengerOptions.Listen"/>) get a durable consumer.</summary>
    private async Task<IReadOnlyList<NatsConsumerBinding>> CreateConsumersAsync(NatsJSContext js, CancellationToken cancellationToken)
    {
        var errors = new List<string>();
        var plans = new List<(HandlerEntry Handler, string Subject, IReadOnlyList<string> PreviousSubjects, Uri Destination)>();

        foreach (var handler in registry.Handlers.Where(h => !h.Descriptor.IsInlineOnly))
        {
            var messageType = handler.Descriptor.MessageType;
            var route = messenger.Routing.Rules.FirstOrDefault(r => r.Destination.Scheme == NatsUri.Scheme && r.Matches(messageType));
            if (route is null && !options.ListenRules.Any(l => l(messageType))) continue;

            string subject;
            try
            {
                subject = NatsNaming.Subject(messageType, route?.Destination, options.SubjectPrefix, types);
            }
            catch (MessengerException ex)
            {
                errors.Add($"{NatsDiagnosticCodes.MissingIdentity}: handler {handler.Descriptor}: {ex.Message}");
                continue;
            }

            if (NatsNaming.ValidateSubject(subject) is { } invalid)
            {
                errors.Add($"{NatsDiagnosticCodes.InvalidSubject}: handler {handler.Descriptor}: {invalid}.");
                continue;
            }

            // a renamed message: producers that still publish the old identity publish to the old subject
            var previousSubjects = route?.Destination is { } destination && !NatsUri.IsDefault(destination)
                ? []
                : types.PreviousNames(types.GetIdentity(messageType).Name).Select(n => NatsNaming.Subject(n, options.SubjectPrefix)).ToArray();
            var explicitDestination = route?.Destination is { } routed && !NatsUri.IsDefault(routed) ? routed : NatsUri.Default;
            plans.Add((handler, subject, previousSubjects, explicitDestination));
        }

        if (plans.Count > 0 && string.IsNullOrWhiteSpace(options.ServiceName))
            errors.Add($"{NatsDiagnosticCodes.MissingServiceName}: this service consumes {plans.Count} handler(s) from NATS, but n.ServiceName is not set. " +
                       "Durable consumer names (and so their positions in the streams) are derived from it — set a stable name, e.g. n.ServiceName = \"ordering\".");
        if (errors.Count > 0) throw new MessengerConfigurationException(errors);

        var serviceName = options.ServiceName!;
        var bindings = new List<NatsConsumerBinding>();
        foreach (var (handler, subject, allPreviousSubjects, destination) in plans)
        {
            var stream = options.Streams.FirstOrDefault(s => s.Subjects.Any(p => NatsNaming.Matches(p, subject)))?.Name
                ?? await FindStreamAsync(js, subject, cancellationToken);
            if (stream is null)
            {
                errors.Add($"{NatsDiagnosticCodes.MissingStream}: no JetStream stream captures subject '{subject}' (handler {handler.Descriptor}). " +
                           "Configure it with n.Stream(...) in the service that owns the message.");
                continue;
            }

            var previousSubjects = new List<string>();
            foreach (var previous in allPreviousSubjects)
            {
                var previousStream = options.Streams.FirstOrDefault(s => s.Subjects.Any(p => NatsNaming.Matches(p, previous)))?.Name
                    ?? await FindStreamAsync(js, previous, cancellationToken);
                if (previousStream == stream) previousSubjects.Add(previous);
            }

            var consumerOptions = options.ConsumerFor(handler.Descriptor);
            var name = NatsNaming.ConsumerName(serviceName, handler.Descriptor);
            var previousNames = handler.Descriptor.PreviousIds.Select(id => NatsNaming.ConsumerName(serviceName, id)).ToArray();
            if (!ordering.IsOrdered(handler.Descriptor.MessageType))
            {
                bindings.Add(await CreateConsumerAsync(js, handler.Descriptor, stream, subject, previousSubjects, name, previousNames, consumerOptions,
                    null, cancellationToken) with { Destination = destination });
                continue;
            }

            if (await CheckPartitionCountAsync(js, stream, name, handler.Descriptor, cancellationToken) is { } stranded)
            {
                errors.Add(stranded);
                continue;
            }

            // ordered: one consumer per partition, one message in flight, one worker
            for (var partition = 0; partition < messenger.Ordering.Partitions; partition++)
            {
                var p = partition;
                bindings.Add(await CreateConsumerAsync(js, handler.Descriptor, stream, NatsNaming.PartitionSubject(subject, p),
                    previousSubjects.Select(s => NatsNaming.PartitionSubject(s, p)).ToArray(), $"{name}-p{p}",
                    previousNames.Select(n => $"{n}-p{p}").ToArray(), consumerOptions, p, cancellationToken) with { Destination = destination });
            }
        }

        if (errors.Count > 0) throw new MessengerConfigurationException(errors);
        return bindings;
    }

    /// <summary>
    /// <c>o.Ordering.Partitions</c> changed since the handler's partition consumers were created (NATS004): keys move to other partitions, so
    /// their order is not kept across the change, and partitions beyond the new count get no consumer here. Such a partition still holding
    /// messages fails the startup (they would be stranded); otherwise a warning. Returns the error, or null.
    /// </summary>
    private async Task<string?> CheckPartitionCountAsync(NatsJSContext js, string stream, string name, HandlerDescriptor handler,
        CancellationToken cancellationToken)
    {
        var partitions = messenger.Ordering.Partitions;
        var existing = new List<(int Partition, ConsumerInfo Info)>();
        await foreach (var consumer in js.ListConsumersAsync(stream, cancellationToken))
        {
            var consumerName = consumer.Info.Name;
            if (consumerName.StartsWith($"{name}-p", StringComparison.Ordinal) &&
                int.TryParse(consumerName.AsSpan(name.Length + 2), System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out var p))
                existing.Add((p, consumer.Info));
        }

        if (existing.Count == 0) return null;
        var previous = existing.Max(e => e.Partition) + 1;
        if (previous == partitions) return null;

        var stranded = existing.Where(e => e.Partition >= partitions && e.Info.NumPending + (ulong)Math.Max(0, e.Info.NumAckPending) > 0)
            .OrderBy(e => e.Partition)
            .ToArray();
        if (stranded.Length > 0)
        {
            return $"{NatsDiagnosticCodes.PartitionCountChanged}: handler {handler}: Ordering.Partitions changed from {previous} to {partitions}, but consumer(s) " +
                   $"{string.Join(", ", stranded.Select(e => $"{e.Info.Name} ({e.Info.NumPending + (ulong)Math.Max(0, e.Info.NumAckPending)} pending)"))} " +
                   "of partitions beyond the new count still hold messages that nothing would consume. Run with the previous count until they are " +
                   "drained (stop the producers first), then change it in every service; or delete the consumers if the messages may be dropped.";
        }

        logger.LogWarning("{Code}: Ordering.Partitions of {Handler} changed from {Previous} to {Partitions}: keys move to other partitions, so " +
                          "messages already in flight are not ordered against new ones; consumers of partitions beyond the new count are no longer " +
                          "used — delete them once every producing service uses the new count",
            NatsDiagnosticCodes.PartitionCountChanged, handler, previous, partitions);
        return null;
    }

    private async Task<NatsConsumerBinding> CreateConsumerAsync(NatsJSContext js, HandlerDescriptor handler, string stream, string subject,
        IReadOnlyList<string> previousSubjects, string name, IReadOnlyList<string> previousNames, NatsConsumerOptions options, int? partition,
        CancellationToken cancellationToken)
    {
        var config = new ConsumerConfig(name)
        {
            DurableName = name,
            AckPolicy = ConsumerConfigAckPolicy.Explicit,
            AckWait = options.AckWait,
            MaxDeliver = options.MaxDeliver,
            DeliverPolicy = options.StartAt == NatsConsumerStart.New ? ConsumerConfigDeliverPolicy.New : ConsumerConfigDeliverPolicy.All,
            Description = handler.Id,
        };
        if (previousSubjects.Count == 0) config.FilterSubject = subject;
        else config.FilterSubjects = [subject, .. previousSubjects];
        if (partition is not null)
            config.MaxAckPending = 1;

        var existing = await FindConsumerAsync(js, stream, name, cancellationToken);
        var previous = new List<INatsJSConsumer>();
        foreach (var previousName in previousNames)
        {
            if (await FindConsumerAsync(js, stream, previousName, cancellationToken) is { } found) previous.Add(found);
        }

        if (existing is not null)
            KeepStartPosition(config, existing.Info);
        else if (previous.Count > 0)
            TakeOver(config, previous, stream);

        INatsJSConsumer consumer;
        try
        {
            consumer = await js.CreateOrUpdateConsumerAsync(stream, config, cancellationToken);
        }
        catch (NatsJSApiException) when (existing is null)
        {
            // another instance created the consumer meanwhile (instances starting together after a rename): its start position cannot be
            // updated ("deliver policy / start sequence can not be updated") — join it with the position it was created with
            if (await FindConsumerAsync(js, stream, name, cancellationToken) is not { } created) throw;
            logger.LogDebug("NATS consumer {Consumer} was created concurrently by another instance; keeping its start position", name);
            KeepStartPosition(config, created.Info);
            consumer = await js.CreateOrUpdateConsumerAsync(stream, config, cancellationToken);
        }

        foreach (var old in previous)
        {
            try
            {
                await js.DeleteConsumerAsync(stream, old.Info.Name, cancellationToken);
                logger.LogInformation("Deleted NATS consumer {Previous} (taken over by {Consumer})", old.Info.Name, name);
            }
            catch (NatsJSApiException ex) when (ex.Error.Code == 404)
            {
                // deleted by another instance taking it over at the same time
            }
        }

        return new NatsConsumerBinding(handler, stream, subject, name, options, consumer) { Partition = partition };
    }

    /// <summary>The start position of an existing consumer cannot be changed — keep it (it may come from a takeover).</summary>
    private static void KeepStartPosition(ConsumerConfig config, ConsumerInfo existing)
    {
        config.DeliverPolicy = existing.Config.DeliverPolicy;
        config.OptStartSeq = existing.Config.OptStartSeq;
        config.OptStartTime = existing.Config.OptStartTime;
    }

    /// <summary>
    /// Takeover after a rename: the new consumer starts where the old consumer(s) stopped instead of at the start policy (which would replay
    /// the stream's history, or skip what arrived while no instance ran). Per old consumer:
    /// <list type="bullet">
    /// <item>nothing pending (every delivered message acknowledged or terminated — also a <c>New</c> consumer that never received anything,
    /// whose ack floor is still 0): right after its last delivered stream sequence — no message twice, none lost;</item>
    /// <item>messages pending (in processing, or waiting out a Nak delay): right after its ack floor — the only position that loses none of
    /// them. The acknowledged messages between the floor and the last delivered one come again: handlers covered by the inbox skip them
    /// (it knows the old handler ids), others run them a second time. The size of that window is logged.</item>
    /// </list>
    /// The earliest of these positions wins. Messages the old consumer delivers between this read and its deletion (instances of the previous
    /// deployment still running) lie after the read position, so they come again too (same inbox rule).
    /// </summary>
    private void TakeOver(ConsumerConfig config, IReadOnlyList<INatsJSConsumer> previous, string stream)
    {
        var start = ulong.MaxValue;
        ulong lastDelivered = 0;
        foreach (var info in previous.Select(c => c.Info))
        {
            var delivered = info.Delivered?.StreamSeq ?? 0;
            var floor = info.AckFloor?.StreamSeq ?? 0;
            start = Math.Min(start, info.NumAckPending == 0 ? Math.Max(delivered, floor) + 1 : floor + 1);
            lastDelivered = Math.Max(lastDelivered, delivered);
        }

        config.DeliverPolicy = ConsumerConfigDeliverPolicy.ByStartSequence;
        config.OptStartSeq = start;

        var replayed = lastDelivered >= start ? lastDelivered - start + 1 : 0;
        if (replayed > 0)
            logger.LogWarning("NATS consumer {Consumer} takes over {Previous} (renamed handler) in stream {Stream}, starting at stream sequence {Sequence}: " +
                              "messages were still pending, so up to {Replayed} already delivered message(s) up to sequence {Delivered} come again " +
                              "(the inbox skips those its handler processed)",
                config.Name, string.Join(", ", previous.Select(c => c.Info.Name)), stream, start, replayed, lastDelivered);
        else
            logger.LogWarning("NATS consumer {Consumer} takes over {Previous} (renamed handler) in stream {Stream}, starting at stream sequence {Sequence}",
                config.Name, string.Join(", ", previous.Select(c => c.Info.Name)), stream, start);
    }

    private static async Task<INatsJSConsumer?> FindConsumerAsync(NatsJSContext js, string stream, string name, CancellationToken cancellationToken)
    {
        try
        {
            return await js.GetConsumerAsync(stream, name, cancellationToken);
        }
        catch (NatsJSApiException ex) when (ex.Error.Code == 404)
        {
            return null;
        }
    }

    private static async Task<string?> FindStreamAsync(NatsJSContext js, string subject, CancellationToken cancellationToken)
    {
        await foreach (var name in js.ListStreamNamesAsync(subject, cancellationToken))
            return name;
        return null;
    }

    private async Task WorkAsync(NatsConsumerBinding binding, CancellationToken stopping)
    {
        var consumeOptions = new NatsJSConsumeOpts { MaxMsgs = 1 };
        while (!stopping.IsCancellationRequested)
        {
            try
            {
                await foreach (var message in binding.Consumer.ConsumeAsync(NatsRawSerializer<byte[]>.Default, consumeOptions, stopping))
                    await ProcessAsync(binding, message, stopping);
            }
            catch (OperationCanceledException) when (stopping.IsCancellationRequested)
            {
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "NATS consumer {Consumer} failed, restarting", binding.ConsumerName);
                await Task.Delay(TimeSpan.FromSeconds(1), stopping).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
        }
    }

    private async Task ProcessAsync(NatsConsumerBinding binding, INatsJSMsg<byte[]> message, CancellationToken stopping)
    {
        SerializedEnvelope? serialized = null;
        Envelope envelope;
        try
        {
            serialized = NatsEnvelopeMapper.FromMessage(message.Headers, message.Data);
            envelope = serializer.Deserialize(serialized);
        }
        catch (MessageVersionTooNewException ex)
        {
            logger.LogWarning(ex, "NATS message on {Subject} is newer than this application knows; redelivering in {Delay}", message.Subject, options.TooNewMessageRetryDelay);
            await AcknowledgeAsync(() => message.NakAsync(new AckOpts { NakDelay = options.TooNewMessageRetryDelay }, stopping), binding);
            return;
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !stopping.IsCancellationRequested)
        {
            await UnreadableAsync(binding, message, serialized, ex, stopping);
            return;
        }

        if (!binding.Handler.MessageType.IsInstanceOfType(envelope.Message))
        {
            // several message types share an explicit subject: this consumer's handler does not take this one (another handler's consumer does)
            logger.LogDebug("NATS consumer {Consumer} skips {Envelope}: not a {MessageType}", binding.ConsumerName, envelope, binding.Handler.MessageType.Name);
            await AcknowledgeAsync(() => message.AckAsync(cancellationToken: stopping), binding);
            return;
        }

        var key = (binding.ConsumerName, message.Metadata?.Sequence.Stream ?? 0);
        var delivered = (int)Math.Min(int.MaxValue, message.Metadata?.NumDelivered ?? 1);
        envelope.HandlerId = binding.Handler.Id;
        envelope.Destination = binding.Destination;
        // attempts survive redeliveries in this instance; after a restart at least the server's delivery count is kept,
        // so the error policy always moves on towards its final decision
        envelope.Attempts = Math.Max(_attempts.GetValueOrDefault(key), delivered - 1);

        ReceiveOutcome outcome;
        using (var progress = new CancellationTokenSource())
        {
            var heartbeat = HeartbeatAsync(message, binding.Options.AckWait / 2, progress.Token);
            try
            {
                outcome = await receiver.ReceiveAsync(envelope, stopping);

                // ordered partition: wait the retry out here, so later messages of the partition stay behind this one
                while (binding.Partition is not null && outcome.Result == ReceiveResult.Retry)
                {
                    await Task.Delay(outcome.RetryDelay, stopping);
                    outcome = await receiver.ReceiveAsync(envelope, stopping);
                }
            }
            finally
            {
                await progress.CancelAsync();
                await heartbeat.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
        }

        switch (outcome.Result)
        {
            case ReceiveResult.Retry:
                _attempts[key] = envelope.Attempts;
                if (_attempts.Count > 10_000) _attempts.Clear(); // bounded; worst case falls back to the server's delivery count
                await AcknowledgeAsync(() => message.NakAsync(new AckOpts { NakDelay = outcome.RetryDelay }, stopping), binding);
                break;

            case ReceiveResult.DeadLettered:
                _attempts.TryRemove(key, out _);
                await AcknowledgeAsync(() => message.AckTerminateAsync(new AckOpts { TerminateReason = "dead-lettered" }, stopping), binding);
                break;

            default:
                _attempts.TryRemove(key, out _);
                await AcknowledgeAsync(() => message.AckAsync(cancellationToken: stopping), binding);
                break;
        }
    }

    /// <summary>
    /// A message that cannot be read: the error rules decide (an unknown type or format is typically waited for — a newer deployment may be
    /// rolling out); the final step stores the raw message as a dead letter, then terminates it.
    /// </summary>
    private async Task UnreadableAsync(NatsConsumerBinding binding, INatsJSMsg<byte[]> message, SerializedEnvelope? serialized, Exception exception,
        CancellationToken stopping)
    {
        var key = (binding.ConsumerName, message.Metadata?.Sequence.Stream ?? 0);
        var delivered = (int)Math.Min(int.MaxValue, message.Metadata?.NumDelivered ?? 1);
        var attempts = Math.Max(_attempts.GetValueOrDefault(key), delivered - 1) + 1;

        var decision = messenger.ErrorHandling.Decide(exception, attempts);
        switch (decision)
        {
            case ErrorDecision.RetryNowDecision:
            case ErrorDecision.RetryAfterDecision:
                var delay = decision is ErrorDecision.RetryAfterDecision retry ? retry.Delay : TimeSpan.Zero;
                logger.LogWarning(exception, "NATS message on {Subject} for {Consumer} cannot be read (attempt {Attempt}); redelivering in {Delay}",
                    message.Subject, binding.ConsumerName, attempts, delay);
                _attempts[key] = attempts;
                if (_attempts.Count > 10_000) _attempts.Clear();
                await AcknowledgeAsync(() => message.NakAsync(new AckOpts { NakDelay = delay }, stopping), binding);
                return;

            case ErrorDecision.DiscardDecision:
                logger.LogWarning(exception, "NATS message on {Subject} for {Consumer} cannot be read (attempt {Attempt}); discarding it",
                    message.Subject, binding.ConsumerName, attempts);
                _attempts.TryRemove(key, out _);
                await AcknowledgeAsync(() => message.AckAsync(cancellationToken: stopping), binding);
                return;
        }

        var envelope = UnreadableEnvelope(binding, message, serialized);
        envelope.Attempts = attempts;
        try
        {
            await deadLetters.AddAsync(new DeadLetter(envelope, binding.Handler.Id, exception, time.GetUtcNow()), stopping);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !stopping.IsCancellationRequested)
        {
            // never Term a message whose only copy is not stored anywhere else
            logger.LogError(ex, "Storing the dead letter of an unreadable NATS message on {Subject} failed; redelivering in {Delay}", message.Subject,
                DeadLetterFailureDelay);
            await AcknowledgeAsync(() => message.NakAsync(new AckOpts { NakDelay = DeadLetterFailureDelay }, stopping), binding);
            return;
        }

        logger.LogError(exception, "NATS message on {Subject} for {Consumer} cannot be read (attempt {Attempt}); moved it to the dead letter queue",
            message.Subject, binding.ConsumerName, attempts);
        _attempts.TryRemove(key, out _);
        await AcknowledgeAsync(() => message.AckTerminateAsync(new AckOpts { TerminateReason = "dead-lettered: cannot be read" }, stopping), binding);
    }

    /// <summary>The raw message as an envelope for the dead letter queue: metadata as far as it could be read, the body and headers unchanged.</summary>
    private static Envelope UnreadableEnvelope(NatsConsumerBinding binding, INatsJSMsg<byte[]> message, SerializedEnvelope? serialized)
    {
        Envelope envelope;
        if (serialized is not null)
        {
            envelope = UnreadableMessage.CreateEnvelope(serialized);
        }
        else
        {
            // not even the messenger headers could be read: keep every header as it came
            var headers = NatsEnvelopeMapper.RawHeaders(message.Headers);
            var id = headers.TryGetValue(NatsEnvelopeMapper.IdHeader, out var raw) && Guid.TryParse(raw, out var parsed) ? parsed
                : headers.TryGetValue(NatsEnvelopeMapper.MsgIdHeader, out raw) && Guid.TryParse(raw, out parsed) ? parsed
                : Guid.CreateVersion7();
            envelope = new Envelope(new UnreadableMessage(headers.GetValueOrDefault(NatsEnvelopeMapper.ContentTypeHeader, ""), message.Data ?? []))
            {
                Id = id,
                MessageType = headers.GetValueOrDefault(NatsEnvelopeMapper.MessageTypeHeader, ""),
                Mode = DeliveryMode.Send,
                CorrelationId = id,
                Headers = headers,
            };
        }

        if (envelope.MessageType.Length > MaxUnreadableMessageTypeLength)
        {
            envelope.Headers.TryAdd(NatsEnvelopeMapper.MessageTypeHeader, envelope.MessageType);
            envelope.MessageType = envelope.MessageType[..MaxUnreadableMessageTypeLength];
        }

        if (envelope.Message is UnreadableMessage { ContentType.Length: > MaxUnreadableContentTypeLength } unreadable)
        {
            envelope.Headers.TryAdd(NatsEnvelopeMapper.ContentTypeHeader, unreadable.ContentType);
            envelope.Message = unreadable with { ContentType = unreadable.ContentType[..MaxUnreadableContentTypeLength] };
        }

        envelope.Headers[MessengerHeaders.SourceAddress] = message.Subject;
        envelope.HandlerId = binding.Handler.Id;
        envelope.Destination = binding.Destination;
        return envelope;
    }

    /// <summary>Tells the server the message is still being processed, so a long handler is not redelivered meanwhile.</summary>
    private static async Task HeartbeatAsync(INatsJSMsg<byte[]> message, TimeSpan interval, CancellationToken cancellationToken)
    {
        if (interval <= TimeSpan.Zero) return;

        using var timer = new PeriodicTimer(interval);
        while (await timer.WaitForNextTickAsync(cancellationToken))
            await message.AckProgressAsync(cancellationToken: cancellationToken);
    }

    private async Task AcknowledgeAsync(Func<ValueTask> acknowledge, NatsConsumerBinding binding)
    {
        try
        {
            await acknowledge();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // the message will be redelivered after AckWait; the inbox (if enabled) drops the duplicate
            logger.LogWarning(ex, "Acknowledging a message of {Consumer} failed", binding.ConsumerName);
        }
    }
}

/// <summary>A durable consumer bound to one local handler.</summary>
public sealed record NatsConsumerBinding(
    HandlerDescriptor Handler,
    string Stream,
    string Subject,
    string ConsumerName,
    NatsConsumerOptions Options,
    INatsJSConsumer Consumer)
{
    /// <summary>Partition of an ordered message (<see cref="OrderedByAttribute"/>); null = unordered consumer.</summary>
    public int? Partition { get; init; }

    /// <summary>The route of the handler's messages: <see cref="NatsUri.Default"/>, or the explicit subject (<see cref="NatsUri.Subject"/>).</summary>
    public Uri Destination { get; init; } = NatsUri.Default;
}

public static class NatsDiagnosticCodes
{
    /// <summary>A message going through NATS has no stable identity (<see cref="MessageIdentityAttribute"/> or a convention) — the subject is derived from it.</summary>
    public const string MissingIdentity = "NATS001";

    /// <summary>No JetStream stream captures the subject.</summary>
    public const string MissingStream = "NATS002";

    /// <summary>Invalid subject (empty token, whitespace or wildcard).</summary>
    public const string InvalidSubject = "NATS003";

    /// <summary>
    /// <c>o.Ordering.Partitions</c> changed since the partition consumers of an ordered message were created — an error when a partition beyond
    /// the new count still holds messages, else a warning.
    /// </summary>
    public const string PartitionCountChanged = "NATS004";

    /// <summary><see cref="NatsMessengerOptions.ServiceName"/> is not set although the service consumes messages (consumer names derive from it).</summary>
    public const string MissingServiceName = "NATS005";
}
