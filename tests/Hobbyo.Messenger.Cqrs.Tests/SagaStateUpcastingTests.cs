using System.Reflection;
using System.Text.Json.Nodes;
using Hobbyo.Messenger.Configuration;
using Hobbyo.Messenger.Cqrs.Sagas;
using Hobbyo.Messenger.ErrorHandling;
using Hobbyo.Messenger.Handlers;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.Cqrs.Tests;

/// <summary>State shape v3: v1 had <c>Name</c>, v2 renamed it to <c>Title</c>, v3 turned the single <c>Tag</c> into <c>Tags</c>. No handlers.</summary>
[SagaVersion(3)]
public sealed class NoteSaga : Saga
{
    public Guid Id { get; set; }

    public string Title { get; set; } = "";

    public List<string> Tags { get; } = [];
}

public sealed class NoteSagaV1ToV2 : SagaStateUpcaster<NoteSaga>
{
    public override int FromVersion => 1;

    public override JsonNode Upcast(JsonNode state)
    {
        state["Title"] = state["Name"]!.DeepClone();
        state.AsObject().Remove("Name");
        return state;
    }
}

public sealed class NoteSagaV2ToV3 : SagaStateUpcaster<NoteSaga>
{
    public override int FromVersion => 2;

    public override JsonNode Upcast(JsonNode state)
    {
        state["Tags"] = new JsonArray(state["Tag"]!.DeepClone());
        state.AsObject().Remove("Tag");
        return state;
    }
}

/// <summary>Saga with a gap in its upcasters (only used with hand-made handler descriptors, so never discovered).</summary>
[SagaVersion(4)]
public sealed class GappySaga : Saga
{
    public Guid Id { get; set; }
}

/// <summary>Open generic, so assembly scanning never picks it up; closed instances are passed to the validator by hand.</summary>
public sealed class FakeStateUpcaster<TMarker>(Type sagaType, int fromVersion) : ISagaStateUpcaster
{
    public Type SagaType => sagaType;

    public int FromVersion => fromVersion;

    public JsonNode Upcast(JsonNode state) => state;
}

public class SagaStateUpcastingTests
{
    private static SagaStateCodec Codec() =>
        new(new SystemTextJsonSagaSerializer(),
            new SagaStateUpcasterRegistry(new MessengerOptions(), new ServiceCollection().BuildServiceProvider(), [new NoteSagaV1ToV2(), new NoteSagaV2ToV3()]));

    [Fact]
    public void Old_state_is_upcast_through_the_chain_on_load()
    {
        var id = Guid.NewGuid();

        var saga = (NoteSaga)Codec().Deserialize(typeof(NoteSaga), $$"""{"Id":"{{id}}","Name":"Shopping","Tag":"home"}""");

        Assert.Equal((id, "Shopping"), (saga.Id, saga.Title));
        Assert.Equal(["home"], saga.Tags);
    }

    [Fact]
    public void State_is_stored_with_its_version_and_round_trips()
    {
        var codec = Codec();
        var saga = new NoteSaga { Id = Guid.NewGuid(), Title = "Trip" };
        saga.Tags.Add("travel");

        var state = codec.Serialize(saga);
        var restored = (NoteSaga)codec.Deserialize(typeof(NoteSaga), state);

        Assert.StartsWith("""{"$version":3,""", state);
        Assert.Equal((saga.Id, "Trip"), (restored.Id, restored.Title));
        Assert.Equal(["travel"], restored.Tags);
    }

    [Fact]
    public void Version_one_state_stays_plain_json()
    {
        var saga = new ReminderSaga { Id = Guid.NewGuid(), Reminded = 2 };

        var state = Codec().Serialize(saga);

        Assert.DoesNotContain(SagaStateCodec.VersionProperty, state);
        Assert.Equal(2, ((ReminderSaga)Codec().Deserialize(typeof(ReminderSaga), state)).Reminded);
    }

    [Fact]
    public async Task Newer_state_than_this_deployment_knows_is_retried_not_dead_lettered()
    {
        await using var host = await CqrsTestHost.StartAsync();

        var ex = Assert.Throws<SagaStateVersionTooNewException>(() =>
            host.Get<SagaStateCodec>().Deserialize(typeof(NoteSaga), $$"""{"$version":4,"Id":"{{Guid.NewGuid()}}"}"""));

        Assert.Equal((4, 3), (ex.StoredVersion, ex.KnownVersion));
        Assert.IsType<ErrorDecision.RetryAfterDecision>(host.Get<MessengerOptions>().ErrorHandling.Decide(ex, 1));
    }

    [Fact]
    public async Task Upcasters_are_discovered_in_the_scanned_assemblies()
    {
        await using var host = await CqrsTestHost.StartAsync();

        var saga = (NoteSaga)host.Get<SagaStateCodec>().Deserialize(typeof(NoteSaga), """{"Name":"Found","Tag":"x"}""");

        Assert.Equal("Found", saga.Title);
    }

    [Fact]
    public void Validator_reports_gaps_duplicates_wrong_versions_and_targets()
    {
        var registry = new SagaStateUpcasterRegistry(new MessengerOptions(), new ServiceCollection().BuildServiceProvider(),
        [
            new FakeStateUpcaster<int>(typeof(GappySaga), 1),
            new FakeStateUpcaster<long>(typeof(GappySaga), 3),
            new FakeStateUpcaster<short>(typeof(GappySaga), 3),     // duplicate v3
            new FakeStateUpcaster<byte>(typeof(GappySaga), 4),      // not below the current version
            new FakeStateUpcaster<char>(typeof(string), 1),         // not a saga
        ]);
        var handler = new HandlerDescriptor(typeof(object), typeof(GappySaga), typeof(object).GetMethod(nameof(ToString), BindingFlags.Public | BindingFlags.Instance)!)
        {
            Kind = CqrsHandlerKinds.Saga,
        };
        var diagnostics = new DiagnosticBag();

        new SagaStateVersioningValidator(registry).Validate([handler], diagnostics);

        Assert.All(diagnostics.Errors, e => Assert.StartsWith(SagaDiagnosticCodes.StateVersioning, e));
        Assert.Contains(diagnostics.Errors, e => e.Contains("none converts v2 → v3"));
        Assert.Contains(diagnostics.Errors, e => e.Contains("v3 state is upcast by more than one"));
        Assert.Contains(diagnostics.Errors, e => e.Contains("v4") && e.Contains("[SagaVersion]"));
        Assert.Contains(diagnostics.Errors, e => e.Contains("'String', which is not a saga"));
    }
}
