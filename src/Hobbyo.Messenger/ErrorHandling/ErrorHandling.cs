using System.Collections.Concurrent;

namespace Hobbyo.Messenger.ErrorHandling;

/// <summary>What to do with a message whose processing failed.</summary>
public abstract record ErrorDecision
{
    public static readonly ErrorDecision RetryNow = new RetryNowDecision();
    public static readonly ErrorDecision DeadLetter = new DeadLetterDecision();
    public static readonly ErrorDecision Discard = new DiscardDecision();

    public static ErrorDecision RetryAfter(TimeSpan delay) => new RetryAfterDecision(delay);

    public sealed record RetryNowDecision : ErrorDecision;
    public sealed record RetryAfterDecision(TimeSpan Delay) : ErrorDecision;
    public sealed record DeadLetterDecision : ErrorDecision;
    public sealed record DiscardDecision : ErrorDecision;
}

/// <summary>Decides the fate of a message after a failure. <see cref="Envelope.Attempts"/> holds the number of attempts so far, including the one that just failed.</summary>
public interface IErrorPolicy
{
    ErrorDecision Decide(Envelope envelope, HandlerDescriptor? handler, Exception exception);
}

/// <summary>
/// Error rules. Precedence (first match wins within a tier):
/// <list type="number">
/// <item><see cref="Library"/> rules — registered by the messenger and its packages for their own exceptions (a message too new for this
/// deployment, an unknown message type, an optimistic-concurrency conflict, a handler that only a newer deployment has, ...). A catch-all
/// such as <c>On&lt;Exception&gt;()</c> never shadows them.</item>
/// <item>Your rules (<see cref="On{TException}"/>) in registration order. A rule of yours overrides a matching library rule when it is
/// declared for the same exception type or a subtype of it (e.g. <c>On&lt;MessageVersionTooNewException&gt;().RetryWithCooldown(...)</c>).</item>
/// <item><see cref="Default"/>.</item>
/// </list>
/// A wrapper exception registered with <see cref="LibraryErrorRules.Unwrap{TException}"/> (e.g. the EF unit of work's rollback-only
/// exception, whose inner exception is the real failure) is decided by its inner exception — unless a rule of yours is declared for the
/// wrapper type itself.
/// </summary>
public sealed class ErrorHandlingOptions
{
    private readonly List<ErrorRule> _rules = [];

    /// <summary>Default rule for exceptions that no other rule matches.</summary>
    public ErrorRule Default { get; } = new ErrorRule(_ => true)
        .RetryWithCooldown(TimeSpan.FromMilliseconds(50), TimeSpan.FromMilliseconds(250), TimeSpan.FromSeconds(1));

    /// <summary>Your rules, in registration order.</summary>
    public IReadOnlyList<ErrorRule> Rules => _rules;

    /// <summary>Rules of the messenger and its packages for their own exceptions — evaluated before <see cref="Rules"/> (see the class remarks).</summary>
    public LibraryErrorRules Library { get; } = new();

    public ErrorRule On<TException>(Func<TException, bool>? filter = null) where TException : Exception
    {
        var rule = ErrorRule.For(filter);
        _rules.Add(rule);
        return rule;
    }

    /// <summary>
    /// Decision for the <paramref name="attempts"/>-th failed attempt (the matching rule by the precedence above, else <see cref="Default"/>).
    /// Transports use it directly for failures before the receiver runs, e.g. a message that cannot be deserialized yet
    /// (<c>MessageVersionTooNewException</c>).
    /// </summary>
    public ErrorDecision Decide(Exception exception, int attempts) => RuleFor(exception).DecisionFor(attempts);

    /// <summary>The rule that applies to <paramref name="exception"/> (by the precedence above; a registered wrapper by its inner exception).</summary>
    public ErrorRule RuleFor(Exception exception)
    {
        if (Library.IsWrapper(exception) && exception.InnerException is { } inner)
            return _rules.FirstOrDefault(r => Library.IsWrapperType(r.ExceptionType) && r.Matches(exception)) ?? RuleFor(inner);

        if (Library.Rules.FirstOrDefault(r => r.Matches(exception)) is { } library)
            return _rules.FirstOrDefault(r => library.ExceptionType.IsAssignableFrom(r.ExceptionType) && r.Matches(exception)) ?? library;

        return _rules.FirstOrDefault(r => r.Matches(exception)) ?? Default;
    }
}

/// <summary>The library tier of <see cref="ErrorHandlingOptions"/> — for packages registering rules for their own exceptions.</summary>
public sealed class LibraryErrorRules
{
    private readonly List<ErrorRule> _rules = [];
    private readonly List<Type> _wrappers = [];

    public IReadOnlyList<ErrorRule> Rules => _rules;

    /// <summary>Wrapper exception types decided by their inner exception (<see cref="Unwrap{TException}"/>).</summary>
    public IReadOnlyList<Type> Wrappers => _wrappers;

    /// <summary>
    /// <typeparamref name="TException"/> only wraps the real failure (its <see cref="Exception.InnerException"/>): the rules are chosen for the
    /// inner exception, so e.g. <c>On&lt;OutOfStockException&gt;()</c> or a library concurrency rule still applies when a package rethrows the
    /// failure wrapped. A rule declared for <typeparamref name="TException"/> itself (or a subtype) still wins.
    /// </summary>
    public LibraryErrorRules Unwrap<TException>() where TException : Exception
    {
        if (!_wrappers.Contains(typeof(TException))) _wrappers.Add(typeof(TException));
        return this;
    }

    internal bool IsWrapper(Exception exception) => _wrappers.Count > 0 && IsWrapperType(exception.GetType());

    internal bool IsWrapperType(Type type) => _wrappers.Any(w => w.IsAssignableFrom(type));

    public ErrorRule On<TException>(Func<TException, bool>? filter = null) where TException : Exception
    {
        var rule = ErrorRule.For(filter);
        _rules.Add(rule);
        return rule;
    }
}

/// <summary>
/// Sequence of steps for the n-th attempt: e.g. <c>Retry(2).RetryWithCooldown(1s, 5s).ThenDeadLetter()</c>
/// = twice immediately, then after 1 s, after 5 s, then dead letter.
/// </summary>
public sealed class ErrorRule(Func<Exception, bool> matches, Type? exceptionType = null)
{
    private readonly List<ErrorDecision> _steps = [];

    public Func<Exception, bool> Matches { get; } = matches;

    /// <summary>The exception type the rule was declared for (<see cref="Exception"/> for a rule built from a predicate only).</summary>
    public Type ExceptionType { get; } = exceptionType ?? typeof(Exception);

    internal static ErrorRule For<TException>(Func<TException, bool>? filter) where TException : Exception =>
        new(ex => ex is TException typed && (filter is null || filter(typed)), typeof(TException));

    public ErrorDecision Final { get; private set; } = ErrorDecision.DeadLetter;

    public ErrorRule Retry(int times)
    {
        for (var i = 0; i < times; i++) _steps.Add(ErrorDecision.RetryNow);
        return this;
    }

    public ErrorRule RetryWithCooldown(params TimeSpan[] delays)
    {
        _steps.AddRange(delays.Select(ErrorDecision.RetryAfter));
        return this;
    }

    public ErrorRule ThenDeadLetter() => Then(ErrorDecision.DeadLetter);

    public ErrorRule ThenDiscard() => Then(ErrorDecision.Discard);

    public ErrorRule DeadLetterImmediately()
    {
        _steps.Clear();
        return ThenDeadLetter();
    }

    public ErrorRule DiscardImmediately()
    {
        _steps.Clear();
        return ThenDiscard();
    }

    private ErrorRule Then(ErrorDecision decision)
    {
        Final = decision;
        return this;
    }

    public ErrorDecision DecisionFor(int attempt) => attempt >= 1 && attempt <= _steps.Count ? _steps[attempt - 1] : Final;
}

public sealed class DefaultErrorPolicy(Configuration.MessengerOptions options) : IErrorPolicy
{
    public ErrorDecision Decide(Envelope envelope, HandlerDescriptor? handler, Exception exception)
    {
        return options.ErrorHandling.Decide(exception, envelope.Attempts);
    }
}

public sealed record DeadLetter(Envelope Envelope, string? HandlerId, Exception Exception, DateTimeOffset FailedAt);

/// <summary>Storage for messages that could not be processed.</summary>
public interface IDeadLetterQueue
{
    ValueTask AddAsync(DeadLetter deadLetter, CancellationToken cancellationToken = default);
}

public sealed class InMemoryDeadLetterQueue : IDeadLetterQueue
{
    private readonly ConcurrentQueue<DeadLetter> _items = new();

    public IReadOnlyCollection<DeadLetter> Items => _items;

    public ValueTask AddAsync(DeadLetter deadLetter, CancellationToken cancellationToken = default)
    {
        _items.Enqueue(deadLetter);
        return ValueTask.CompletedTask;
    }
}
