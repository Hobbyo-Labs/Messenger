using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.Cqrs.Tests;

// Domain built on the library base classes (Hobbyo.Messenger.Cqrs.Aggregate<TId, TEvent>).
// Not configured via CqrsOptions.Aggregates(...) — it is discovered by the default predicate.

public record OpenSurvey(Guid SurveyId, string Question) : ICommand;
public record CastVote(Guid SurveyId, string Option) : ICommand;

public abstract record SurveyEvent : IEvent;
public sealed record SurveyOpened(Guid SurveyId, string Question) : SurveyEvent;
public sealed record VoteCast(Guid SurveyId, string Option) : SurveyEvent;

public sealed class Survey : Aggregate<Guid, SurveyEvent>
{
    private Survey() { }

    public string Question { get; private set; } = "";

    public List<string> Votes { get; } = [];

    public static Survey Handle(OpenSurvey command)
    {
        if (string.IsNullOrWhiteSpace(command.Question))
            throw new ArgumentException("Question must not be empty.");

        var survey = new Survey();
        survey.Record(new SurveyOpened(command.SurveyId, command.Question));
        return survey;
    }

    public void Handle(CastVote command)
    {
        if (string.IsNullOrWhiteSpace(command.Option))
            throw new ArgumentException("Option must not be empty.");

        Record(new VoteCast(Id, command.Option));
    }

    public static Survey Rehydrate(IEnumerable<SurveyEvent> history)
    {
        var survey = new Survey();
        survey.Replay(history);
        return survey;
    }

    protected override void Apply(SurveyEvent @event)
    {
        switch (@event)
        {
            case SurveyOpened opened:
                Id = opened.SurveyId;
                Question = opened.Question;
                break;
            case VoteCast vote:
                Votes.Add(vote.Option);
                break;
        }
    }
}

/// <summary>Untyped events via <see cref="Hobbyo.Messenger.Cqrs.Aggregate{TId}"/> (the test domain has its own <c>Aggregate&lt;T&gt;</c>).</summary>
public sealed class Note : Hobbyo.Messenger.Cqrs.Aggregate<Guid>
{
    public string Text { get; private set; } = "";

    public void Write(Guid id, string text) => Record(new NoteWritten(id, text));

    protected override void Apply(object @event)
    {
        if (@event is NoteWritten written)
        {
            Id = written.NoteId;
            Text = written.Text;
        }
    }
}

public sealed record NoteWritten(Guid NoteId, string Text);

public sealed class Ballot(Guid id) : Entity<Guid>
{
    public Guid Value => Id;

    public Ballot Init()
    {
        Id = id;
        return this;
    }
}

public sealed class SurveyRepository : IEntityLoader<Survey, Guid>, IEntityStore<Survey>
{
    public ConcurrentDictionary<Guid, Survey> Items { get; } = new();

    public ValueTask<Survey?> FindAsync(Guid id, CancellationToken cancellationToken) => ValueTask.FromResult(Items.GetValueOrDefault(id));

    public ValueTask AddAsync(Survey entity, CancellationToken cancellationToken)
    {
        Items[entity.Id] = entity;
        return ValueTask.CompletedTask;
    }
}

[Handler]
public static class SurveySubscribers
{
    public static void Handle(SurveyEvent e, Journal journal) => journal.Received.Enqueue(e);
}

public static class AggregateBaseTestDomain
{
    /// <summary>The test aggregate is discovered in every <see cref="CqrsTestHost"/> — its store must always be registered.</summary>
    public static void Register(IServiceCollection services)
    {
        services.AddSingleton<SurveyRepository>();
        services.AddSingleton<IEntityLoader<Survey, Guid>>(sp => sp.GetRequiredService<SurveyRepository>());
        services.AddSingleton<IEntityStore<Survey>>(sp => sp.GetRequiredService<SurveyRepository>());
    }
}

public class AggregateBaseTests
{
    [Fact]
    public void Record_applies_the_event_and_queues_it()
    {
        var id = Guid.NewGuid();

        var survey = Survey.Handle(new OpenSurvey(id, "Board games?"));
        survey.Handle(new CastVote(id, "yes"));

        Assert.Equal(id, survey.Id);
        Assert.Equal("Board games?", survey.Question);
        Assert.Equal(["yes"], survey.Votes);
        Assert.Equal<SurveyEvent>([new SurveyOpened(id, "Board games?"), new VoteCast(id, "yes")], survey.PendingEvents);
    }

    [Fact]
    public void Flush_and_dequeue_empty_the_queue()
    {
        var id = Guid.NewGuid();
        var survey = Survey.Handle(new OpenSurvey(id, "Q"));

        Assert.Single(survey.FlushEvents());
        Assert.Empty(survey.PendingEvents);

        survey.Handle(new CastVote(id, "no"));
        var dequeued = ((IHasDomainEvents)survey).DequeueDomainEvents();
        Assert.Equal([new VoteCast(id, "no")], dequeued);
        Assert.Empty(survey.PendingEvents);
    }

    [Fact]
    public void Validation_failure_records_nothing()
    {
        var survey = Survey.Handle(new OpenSurvey(Guid.NewGuid(), "Q"));
        survey.FlushEvents();

        Assert.Throws<ArgumentException>(() => survey.Handle(new CastVote(survey.Id, " ")));

        Assert.Empty(survey.Votes);
        Assert.Empty(survey.PendingEvents);
    }

    [Fact]
    public void Replay_rebuilds_state_without_queueing()
    {
        var id = Guid.NewGuid();

        var survey = Survey.Rehydrate([new SurveyOpened(id, "Q"), new VoteCast(id, "a"), new VoteCast(id, "b")]);

        Assert.Equal(id, survey.Id);
        Assert.Equal(["a", "b"], survey.Votes);
        Assert.Empty(survey.PendingEvents);
    }

    [Fact]
    public void Untyped_aggregate_records_any_event()
    {
        var id = Guid.NewGuid();
        var note = new Note();

        note.Write(id, "hello");

        Assert.Equal(id, note.Id);
        Assert.Equal([new NoteWritten(id, "hello")], note.FlushEvents());
    }

    [Fact]
    public void Entities_are_equal_by_type_and_id()
    {
        var id = Guid.NewGuid();
        var a = Survey.Rehydrate([new SurveyOpened(id, "Q")]);
        var b = Survey.Rehydrate([new SurveyOpened(id, "other")]);
        var other = Survey.Rehydrate([new SurveyOpened(Guid.NewGuid(), "Q")]);

        Assert.True(a == b);
        Assert.Equal(a.GetHashCode(), b.GetHashCode());
        Assert.True(a != other);
        Assert.False(a.Equals(new Ballot(id).Init()));
    }

    [Fact]
    public void Transient_entities_are_equal_only_to_themselves()
    {
        var a = new Ballot(Guid.NewGuid());
        var b = new Ballot(Guid.NewGuid());

        Assert.Equal(a, a);
        Assert.NotEqual(a, b);
    }

    [Fact]
    public async Task Aggregate_deriving_from_the_base_is_discovered_and_handled_through_the_bus()
    {
        await using var host = await CqrsTestHost.StartAsync(o => o.Discovery.AddHandler(typeof(SurveySubscribers)));
        var id = Guid.NewGuid();

        await host.TrackAsync(bus => bus.InvokeAsync(new OpenSurvey(id, "Board games?")));
        var tracker = await host.TrackAsync(bus => bus.InvokeAsync(new CastVote(id, "yes")));

        var survey = host.Get<SurveyRepository>().Items[id];
        Assert.Equal(["yes"], survey.Votes);
        Assert.Empty(survey.PendingEvents);
        Assert.Equal([new VoteCast(id, "yes")], tracker.ProcessedMessages<VoteCast>());
        Assert.Equal<object>([new SurveyOpened(id, "Board games?"), new VoteCast(id, "yes")], host.Get<Journal>().Received);
    }
}
