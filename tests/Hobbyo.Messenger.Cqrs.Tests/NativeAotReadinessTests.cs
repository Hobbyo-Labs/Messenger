using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using Hobbyo.Messenger.Cqrs.Entities;
using Hobbyo.Messenger.Handlers;
using Hobbyo.Messenger.Cqrs.Sagas;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;

namespace Hobbyo.Messenger.Cqrs.Tests;

/// <summary>Source-generated JSON metadata of saga states, as a Native AOT app registers it (<c>o.Serialization.AddJsonContext</c>).</summary>
[JsonSerializable(typeof(ShapeSaga))]
[JsonSerializable(typeof(StrictSaga))]   // the JSON-stored sagas every CqrsTestHost discovers
[JsonSerializable(typeof(FragileSaga))]
[JsonSerializable(typeof(Renames.TabSaga))]
internal sealed partial class SagaStateJson : JsonSerializerContext;

/// <summary>An id that validates itself — a conversion must surface its own exception.</summary>
public readonly record struct CheckedId
{
    public CheckedId(Guid value) => Value = value != Guid.Empty ? value : throw new ArgumentException("Empty id.", nameof(value));

    public Guid Value { get; }
}

public record ThrowingNotFoundPing(Guid FragileId) : IEvent;

[JsonSagaStorage]
public sealed class FragileSaga : Saga
{
    public Guid Id { get; set; }

    public void Handle(ThrowingNotFoundPing e) { }

    public static void NotFound(ThrowingNotFoundPing e) => throw new InvalidOperationException("NotFound failed.");
}

/// <summary>The CQRS paths that must work without reflection-emitted code or reflection-based JSON (Native AOT), exercised on the JIT.</summary>
public class NativeAotReadinessTests
{
    [Fact]
    public void Saga_state_from_a_source_generated_context_matches_the_reflection_format()
    {
        var saga = new ShapeSaga(Guid.NewGuid(), "shape");
        saga.See(1);
        saga.See(2);

        var generated = new SystemTextJsonSagaSerializer(SagaStateJson.Default);
        var json = generated.Serialize(saga);
        var restored = (ShapeSaga)generated.Deserialize(typeof(ShapeSaga), json);

        // stored state must not depend on where the metadata comes from (existing rows stay readable after switching to AOT)
        Assert.Equal(new SystemTextJsonSagaSerializer().Serialize(saga), json);
        Assert.Equal(saga.Id, restored.Id);                 // private setter
        Assert.Equal("shape", restored.Name);
        Assert.Equal([1, 2], restored.Seen.Order());        // get-only collection, populated
        Assert.DoesNotContain("Computed", json);            // computed, not stored
        Assert.DoesNotContain(nameof(Saga.IsCompleted), json);
    }

    [Fact]
    public void Custom_options_without_a_resolver_still_serialize_with_reflection()
    {
        var serializer = new SystemTextJsonSagaSerializer(new System.Text.Json.JsonSerializerOptions { WriteIndented = true });

        var json = serializer.Serialize(new StrictSaga { Id = Guid.Empty });

        Assert.Contains("\n", json); // the options are used as they are
        Assert.Equal(Guid.Empty, ((StrictSaga)serializer.Deserialize(typeof(StrictSaga), json)).Id);
    }

    [Fact]
    public void Saga_type_missing_from_the_chain_fails_with_the_line_to_add()
    {
        var serializer = new SystemTextJsonSagaSerializer(JsonTypeInfoResolver.Combine());

        var ex = Assert.Throws<MessengerException>(() => serializer.Serialize(new ShapeSaga(Guid.NewGuid(), "x")));

        Assert.Contains(DiagnosticCodes.MissingJsonTypeInfo, ex.Message);
        Assert.Contains($"[JsonSerializable(typeof({typeof(ShapeSaga).FullName}))]", ex.Message);
    }

    [Fact]
    public async Task Json_saga_store_uses_the_messenger_json_chain()
    {
        await using var host = await CqrsTestHost.StartAsync(
            o =>
            {
                o.Serialization.AddJsonContext(SagaStateJson.Default);
                o.Serialization.JsonReflectionFallback = false;
            },
            services: s => s.AddSingleton<TimeProvider>(new FakeTimeProvider(DateTimeOffset.UtcNow)));
        var saga = new ShapeSaga(Guid.NewGuid(), "chain");
        saga.See(7);

        var restored = host.Get<ISagaSerializer>().Deserialize(typeof(ShapeSaga), host.Get<ISagaSerializer>().Serialize(saga));
        var strict = new StrictSaga { Id = Guid.NewGuid() };
        var tracker = await host.TrackAsync(bus => bus.PublishAsync(new StrictStarted(strict.Id)).AsTask()); // stored by the JSON store

        Assert.Equal([7], ((ShapeSaga)restored).Seen);
        Assert.DoesNotContain(tracker.Processed, p => p.Exception is not null);
        Assert.Throws<MessengerException>(() => host.Get<ISagaSerializer>().Serialize(new OrderSaga())); // not in the context, no fallback
    }

    [Fact]
    public async Task Without_reflection_json_a_saga_state_missing_from_the_chain_fails_at_startup()
    {
        var ex = await Assert.ThrowsAnyAsync<Exception>(() => CqrsTestHost.StartAsync(
            o => o.Serialization.JsonReflectionFallback = false,
            services: s => s.AddSingleton<TimeProvider>(new FakeTimeProvider(DateTimeOffset.UtcNow))));

        Assert.Contains(DiagnosticCodes.MissingJsonTypeInfo, ex.Message);
        Assert.Contains($"'{typeof(StrictSaga).FullName}' (saga state (JSON saga store))", ex.Message);
        Assert.DoesNotContain(typeof(OrderSaga).FullName!, ex.Message); // entity store in CqrsTestHost — no JSON
    }

    [Theory]
    [InlineData(typeof(HashSet<int>), true)]
    [InlineData(typeof(SortedSet<string>), true)]
    [InlineData(typeof(ISet<Guid>), true)]
    [InlineData(typeof(ICollection<int>), true)]
    [InlineData(typeof(Dictionary<string, int>), true)]
    [InlineData(typeof(IDictionary<string, int>), true)]
    [InlineData(typeof(LinkedList<int>), true)]
    [InlineData(typeof(IReadOnlyList<int>), false)]
    [InlineData(typeof(IReadOnlyCollection<int>), false)]
    [InlineData(typeof(int[]), false)]
    [InlineData(typeof(string), false)]
    public void Get_only_collections_are_recognized_without_the_interface_list(Type type, bool mutable) =>
        // under Native AOT a HashSet<T> filled by source-generated code may not list ICollection<T> — the saga state must still be populated
        Assert.Equal(mutable, SystemTextJsonSagaSerializer.IsKnownMutableCollection(type));

    [Theory]
    [InlineData(typeof(int), "42", 42)]
    [InlineData(typeof(long), "-7", -7L)]
    [InlineData(typeof(Guid), "6f9619ff-8b86-d011-b42d-00cf4fc964ff", null)]
    public void Primitive_ids_are_parsed_from_their_invariant_text(Type idType, string text, object? expected)
    {
        var convert = new DefaultIdConverter().CreateConverter(typeof(string), idType)!;

        Assert.Equal(expected ?? Guid.Parse(text), convert(text));
    }

    [Fact]
    public void Id_conversion_surfaces_the_exception_of_the_id_type()
    {
        var convert = new DefaultIdConverter().CreateConverter(typeof(Guid), typeof(CheckedId))!;

        Assert.Equal(new CheckedId(Guid.Parse("6f9619ff-8b86-d011-b42d-00cf4fc964ff")), convert(Guid.Parse("6f9619ff-8b86-d011-b42d-00cf4fc964ff")));
        Assert.Equal("value", Assert.Throws<ArgumentException>(() => convert(Guid.Empty)).ParamName); // not a TargetInvocationException
    }

    [Fact]
    public void Without_dynamic_code_an_undeclared_entity_names_the_declaration_to_add()
    {
        using var services = SurveyServices();
        var access = new DependencyInjectionEntityAccess(new CqrsOptions(), dynamicCode: false);

        var error = access.ValidateLoader(typeof(Survey), typeof(Guid), services.GetRequiredService<IServiceProviderIsService>());

        Assert.Contains("o.Entity<Survey, Guid>()", error);
        Assert.Null(new DependencyInjectionEntityAccess(new CqrsOptions(), dynamicCode: true)
            .ValidateLoader(typeof(Survey), typeof(Guid), services.GetRequiredService<IServiceProviderIsService>()));
    }

    [Fact]
    public async Task Without_dynamic_code_a_declared_entity_is_loaded_and_stored_through_typed_code()
    {
        using var services = SurveyServices();
        var access = new DependencyInjectionEntityAccess(new CqrsOptions().Entity<Survey, Guid>(), dynamicCode: false);
        var id = Guid.NewGuid();
        var survey = Survey.Handle(new OpenSurvey(id, "Lunch?"));

        Assert.Null(access.ValidateLoader(typeof(Survey), typeof(Guid), services.GetRequiredService<IServiceProviderIsService>()));
        await access.AddAsync(services, survey, default);
        Assert.Same(survey, await access.LoadAsync(services, typeof(Survey), typeof(Guid), id, default));
        Assert.Contains("o.Entity<Survey, Int32>()", // declared with another id type
            access.ValidateLoader(typeof(Survey), typeof(int), services.GetRequiredService<IServiceProviderIsService>()));
    }

    [Fact]
    public async Task Exception_of_a_NotFound_method_is_the_one_it_threw()
    {
        await using var host = await CqrsTestHost.StartAsync(o => o.Discovery.AddHandler(typeof(ReserveItemsHandler)),
            services: s => s.AddSingleton<TimeProvider>(new FakeTimeProvider(DateTimeOffset.UtcNow)));

        await host.InScopeAsync(sp => sp.GetRequiredService<IMessageBus>().PublishAsync(new ThrowingNotFoundPing(Guid.NewGuid())).AsTask());

        // the failure is retried on the fake clock, so the tracker does not get idle — wait for the first attempt
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (!host.Tracker.Processed.Any(p => p.Envelope.Message is ThrowingNotFoundPing) && DateTime.UtcNow < deadline)
            await Task.Delay(10);

        var failed = host.Tracker.Processed.First(p => p.Envelope.Message is ThrowingNotFoundPing);
        Assert.IsType<InvalidOperationException>(failed.Exception); // generated call and reflection fallback alike
    }

    private static ServiceProvider SurveyServices()
    {
        var services = new ServiceCollection();
        AggregateBaseTestDomain.Register(services);
        return services.BuildServiceProvider();
    }
}
