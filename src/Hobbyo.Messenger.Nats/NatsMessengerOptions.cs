using NATS.Client.Core;

namespace Hobbyo.Messenger.Nats;

/// <summary>
/// Configuration of the NATS JetStream transport (<see cref="NatsMessengerBuilderExtensions.AddNats"/>).
/// <code>
/// builder.AddNats(n =&gt;
/// {
///     n.Url = "nats://localhost:4222";
///     n.ServiceName = "ordering";
///     n.Stream("ORDERING", "hobbyo.order.&gt;", s =&gt; s.MaxAge = TimeSpan.FromDays(30));
/// });
/// o.Routing.Route&lt;IIntegrationEvent&gt;(NatsUri.Default);
/// </code>
/// </summary>
public sealed class NatsMessengerOptions
{
    private readonly List<NatsStreamOptions> _streams = [];
    private readonly List<Func<Type, bool>> _listen = [];
    private readonly List<Action<HandlerDescriptor, NatsConsumerOptions>> _consumerConfigurations = [];

    public string Url { get; set; } = "nats://localhost:4222";

    /// <summary>First token of every derived subject: <c>{prefix}.{message identity}</c>, e.g. <c>hobbyo.order.order-placed</c>.</summary>
    public string SubjectPrefix { get; set; } = "hobbyo";

    /// <summary>
    /// Name of this service — the prefix of durable consumer names (<c>{service}-{handler}-{hash}</c>). Instances of the same service
    /// share consumers (work queue); different services get their own (each receives its own copy of an event).
    /// <para>
    /// Required (NATS005 at startup) as soon as this service consumes anything: the consumer position lives under the name, so it must be
    /// stable across deployments — a value derived from the entry assembly would change with a project rename (or differ between a host and
    /// a test runner) and silently start new consumers from the beginning of the stream. A pure producer may leave it unset.
    /// </para>
    /// </summary>
    public string? ServiceName { get; set; }

    /// <summary>Create/update the configured streams at startup (default), or only verify that they exist.</summary>
    public NatsStreamProvisioning StreamProvisioning { get; set; } = NatsStreamProvisioning.CreateOrUpdate;

    /// <summary>Defaults of every consumer; adjust per handler with <see cref="ConfigureConsumer"/>.</summary>
    public NatsConsumerOptions Consumers { get; } = new();

    /// <summary>How long a message newer than this application knows waits before it is redelivered (an older deployment is running).</summary>
    public TimeSpan TooNewMessageRetryDelay { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Adjusts the connection options (TLS, auth, reconnects, ...). <see cref="Url"/> and the connection name are set before.</summary>
    public Func<NatsOpts, NatsOpts>? ConfigureConnection { get; set; }

    /// <summary>Uses an existing connection (e.g. registered in DI) instead of creating one. The transport does not dispose it.</summary>
    public Func<IServiceProvider, INatsConnection>? Connection { get; set; }

    public IReadOnlyList<NatsStreamOptions> Streams => _streams;

    internal IReadOnlyList<Func<Type, bool>> ListenRules => _listen;

    /// <summary>A stream owned by this service. Usually one per module — the owner of the messages, e.g. <c>ORDERING</c> with <c>hobbyo.order.&gt;</c>.</summary>
    public NatsMessengerOptions Stream(string name, string subject, Action<NatsStreamOptions>? configure = null) =>
        Stream(name, [subject], configure);

    public NatsMessengerOptions Stream(string name, string[] subjects, Action<NatsStreamOptions>? configure = null)
    {
        var stream = new NatsStreamOptions(name, subjects);
        configure?.Invoke(stream);
        _streams.Add(stream);
        return this;
    }

    /// <summary>
    /// Local handlers of matching messages consume them from NATS even though this service does not route them there
    /// (typically events published by another service). Messages routed to a <c>nats://</c> destination are consumed automatically.
    /// </summary>
    public NatsMessengerOptions Listen(Func<Type, bool> predicate)
    {
        _listen.Add(predicate);
        return this;
    }

    public NatsMessengerOptions Listen<TMessage>() => Listen(t => typeof(TMessage).IsAssignableFrom(t));

    /// <summary>Per-handler consumer settings, e.g. <c>(h, c) =&gt; { if (h.Kind == "saga") c.MaxParallelism = 1; }</c>.</summary>
    public NatsMessengerOptions ConfigureConsumer(Action<HandlerDescriptor, NatsConsumerOptions> configure)
    {
        _consumerConfigurations.Add(configure);
        return this;
    }

    internal NatsConsumerOptions ConsumerFor(HandlerDescriptor handler)
    {
        var options = Consumers.Clone();
        foreach (var configure in _consumerConfigurations)
            configure(handler, options);
        return options;
    }
}

public enum NatsStreamProvisioning
{
    /// <summary>Streams are created or updated from the configuration at startup.</summary>
    CreateOrUpdate,

    /// <summary>Streams are managed elsewhere (ops, another service); startup only checks that they exist.</summary>
    VerifyOnly,
}

public sealed class NatsStreamOptions(string name, string[] subjects)
{
    public string Name { get; } = name;

    public IReadOnlyList<string> Subjects { get; } = subjects;

    /// <summary>How long messages are kept (null = no limit).</summary>
    public TimeSpan? MaxAge { get; set; }

    public long? MaxBytes { get; set; }

    public int Replicas { get; set; } = 1;

    /// <summary>JetStream deduplicates publishes with the same <c>Nats-Msg-Id</c> (= envelope id) within this window.</summary>
    public TimeSpan DuplicateWindow { get; set; } = TimeSpan.FromMinutes(2);

    /// <summary>Keep messages in memory instead of files (tests).</summary>
    public bool InMemory { get; set; }
}

public enum NatsConsumerStart
{
    /// <summary>A new consumer starts at the beginning of the stream (nothing published before the first start is lost).</summary>
    All,

    /// <summary>A new consumer only receives messages published after it was created.</summary>
    New,
}

public sealed class NatsConsumerOptions
{
    /// <summary>Messages of one consumer processed in parallel in this instance (each worker pulls one message at a time).</summary>
    public int MaxParallelism { get; set; } = 4;

    /// <summary>
    /// Redelivery timeout of an unacknowledged message. Long handlers do not need a larger value — the transport reports progress
    /// every half of it while the handler runs.
    /// </summary>
    public TimeSpan AckWait { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Server-side delivery limit (-1 = unlimited; the error policy decides about dead letters).</summary>
    public long MaxDeliver { get; set; } = -1;

    public NatsConsumerStart StartAt { get; set; } = NatsConsumerStart.All;

    internal NatsConsumerOptions Clone() => (NatsConsumerOptions)MemberwiseClone();
}

/// <summary>Destinations of the NATS transport.</summary>
public static class NatsUri
{
    public const string Scheme = "nats";

    /// <summary><c>nats://default</c> — the subject is derived from the message identity: <c>{prefix}.{identity}</c>.</summary>
    public static Uri Default { get; } = new("nats://default");

    /// <summary>An explicit subject, e.g. <c>nats://legacy.orders</c>.</summary>
    /// <exception cref="ArgumentException">The subject contains an upper-case letter: it travels as a URI host, which is lower-cased, while
    /// NATS subjects are case-sensitive.</exception>
    public static Uri Subject(string subject)
    {
        if (subject.Any(char.IsUpper))
            throw new ArgumentException($"NATS subject '{subject}' must be lower-case: it travels as a URI host, which is lower-cased.", nameof(subject));
        return new($"{Scheme}://{subject}");
    }

    /// <summary>The host as written in the URI (before lower-casing), or null.</summary>
    internal static string? WrittenHost(Uri destination)
    {
        var text = destination.OriginalString;
        var start = text.IndexOf("://", StringComparison.Ordinal);
        if (start < 0) return null;
        start += 3;
        var end = text.IndexOfAny(['/', '?', '#', ':'], start);
        return end < 0 ? text[start..] : text[start..end];
    }

    internal static bool IsDefault(Uri destination) => string.Equals(destination.Host, "default", StringComparison.OrdinalIgnoreCase);
}
