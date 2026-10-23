using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using Hobbyo.Messenger.Configuration;
using Hobbyo.Messenger.Handlers;
using Hobbyo.Messenger.Serialization;
using Hobbyo.Messenger.Upcasting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Hobbyo.Messenger.Tests;

[JsonSerializable(typeof(JsonChainTests.OrderShipped))]
[JsonSerializable(typeof(JsonChainTests.ParcelV2))]
internal partial class ShippingJson : JsonSerializerContext;

[JsonSerializable(typeof(JsonChainTests.ParcelV1))]
internal partial class ParcelJson : JsonSerializerContext;

/// <summary>The JSON chain (<c>o.Serialization.AddJsonContext</c>), MSG015 and metadata conversions without reflection.</summary>
public class JsonChainTests
{
    [MessageIdentity("json.order-shipped")]
    public record OrderShipped(Guid OrderId, string Carrier);

    [MessageIdentity("json.order-billed")]
    public record OrderBilled(Guid OrderId);

    [MessageIdentity("json.parcel", Version = 1)]
    public record ParcelV1(string Code);

    [MessageIdentity("json.parcel", Version = 2)]
    public record ParcelV2(string Code, int Weight);

    public sealed class ParcelUpcaster : IUpcaster<ParcelV1, ParcelV2>
    {
        public ParcelV2 Upcast(ParcelV1 message) => new(message.Code, 0);
    }

    /// <summary>Implements the interface explicitly — Native AOT has no generic helper for it. Abstract: not discovered by the other tests.</summary>
    public abstract class HiddenParcelUpcaster : IUpcaster<ParcelV1, ParcelV2>
    {
        ParcelV2 IUpcaster<ParcelV1, ParcelV2>.Upcast(ParcelV1 message) => new(message.Code, 1);

        /// <summary>Same name and parameter, but not the interface method — must not be taken for it.</summary>
        public string Upcast(ParcelV1 message) => message.Code;
    }

    public record ShipmentState(Guid OrderId, int Parcels);

    public static class ShippingHandlers
    {
        public static void Handle(OrderShipped message) { }

        public static void Handle(OrderBilled message) { }

        public static void Handle(ParcelV2 message) { }
    }

    private sealed class StateRequirements : IJsonTypeRequirementSource
    {
        public IEnumerable<JsonTypeRequirement> GetRequiredTypes(IReadOnlyList<HandlerDescriptor> handlers) => [new(typeof(ShipmentState), "saga state (test store)")];
    }

    private static Task<TestHost> StartAsync(Action<MessengerOptions> configure, Action<IServiceCollection>? services = null) =>
        TestHost.StartAsync(o =>
        {
            o.Discovery.AddHandler(typeof(ShippingHandlers));
            o.Serialization.JsonReflectionFallback = false;
            o.Serialization.AddJsonContext(ShippingJson.Default);
            configure(o);
        }, services);

    [Fact]
    public async Task Without_reflection_a_routed_message_missing_from_the_contexts_fails_at_startup()
    {
        var ex = await Assert.ThrowsAsync<MessengerConfigurationException>(() => StartAsync(o =>
        {
            o.Routing.Route<OrderShipped>(new Uri("nats://shipping"));
            o.Routing.Route<OrderBilled>(new Uri("nats://billing"));
        }));

        var error = Assert.Single(ex.Errors);
        Assert.StartsWith(DiagnosticCodes.MissingJsonTypeInfo, error);
        Assert.Contains($"'{typeof(OrderBilled).FullName}' (routed to nats://billing", error);
        Assert.Contains("[JsonSerializable(typeof(Hobbyo.Messenger.Tests.JsonChainTests.OrderBilled))]", error);
        Assert.Contains("o.Serialization.AddJsonContext(", error);
        Assert.DoesNotContain(nameof(OrderShipped), error);
    }

    [Fact]
    public async Task With_the_reflection_fallback_nothing_is_required()
    {
        await using var host = await TestHost.StartAsync(o =>
        {
            o.Discovery.AddHandler(typeof(ShippingHandlers));
            o.Serialization.AddJsonContext(ShippingJson.Default);
            o.Routing.Route<OrderBilled>(new Uri("nats://billing"));
        });

        Assert.True(host.Services.GetRequiredService<MessengerOptions>().Serialization.JsonReflectionFallback);
    }

    [Fact]
    public async Task Older_versions_of_a_routed_message_must_resolve_too()
    {
        var ex = await Assert.ThrowsAsync<MessengerConfigurationException>(() =>
            StartAsync(o => o.Routing.Route<ParcelV2>(new Uri("nats://parcels"))));

        var error = Assert.Single(ex.Errors);
        Assert.Contains($"'{typeof(ParcelV1).FullName}' (version 1 of 'json.parcel')", error);
        Assert.DoesNotContain(typeof(ParcelV2).FullName + "'", error);

        // a second context completes the chain
        await using var host = await StartAsync(o =>
        {
            o.Routing.Route<ParcelV2>(new Uri("nats://parcels"));
            o.Serialization.AddJsonContext(ParcelJson.Default);
        });
    }

    [Fact]
    public async Task Types_of_requirement_sources_must_resolve()
    {
        var ex = await Assert.ThrowsAsync<MessengerConfigurationException>(() => StartAsync(_ => { },
            services => services.TryAddEnumerable(ServiceDescriptor.Singleton<IJsonTypeRequirementSource, StateRequirements>())));

        var error = Assert.Single(ex.Errors);
        Assert.StartsWith(DiagnosticCodes.MissingJsonTypeInfo, error);
        Assert.Contains($"'{typeof(ShipmentState).FullName}' (saga state (test store))", error);
    }

    [Fact]
    public async Task The_default_serializer_uses_the_chain_and_keeps_the_wire_format()
    {
        await using var host = await StartAsync(_ => { });
        var serializer = host.Services.GetRequiredService<IMessageSerializer>();
        var message = new OrderShipped(Guid.NewGuid(), "DHL");

        var bytes = serializer.Serialize(message, typeof(OrderShipped));

        // same bytes as the reflection-based serializer (web defaults, camelCase) — services in both modes interoperate
        Assert.Equal(new SystemTextJsonMessageSerializer().Serialize(message, typeof(OrderShipped)), bytes);
        Assert.Equal(message, serializer.Deserialize(bytes, typeof(OrderShipped)));

        // not in the chain and no reflection: a clear error instead of a reflection-based payload
        var ex = Assert.Throws<MessengerException>(() => serializer.Serialize(new OrderBilled(Guid.NewGuid()), typeof(OrderBilled)));
        Assert.StartsWith(DiagnosticCodes.MissingJsonTypeInfo, ex.Message);
        Assert.Contains("[JsonSerializable(typeof(Hobbyo.Messenger.Tests.JsonChainTests.OrderBilled))]", ex.Message);
    }

    [Fact]
    public void The_chain_asks_the_contexts_in_order_then_reflection_only_with_the_fallback()
    {
        var withFallback = new SerializationOptions();
        withFallback.AddJsonContext(ShippingJson.Default);
        var withoutFallback = new SerializationOptions { JsonReflectionFallback = false };
        withoutFallback.AddJsonContext(ShippingJson.Default);

        Assert.True(withFallback.JsonOptions.TryGetTypeInfo(typeof(OrderBilled), out _));
        Assert.True(withoutFallback.JsonOptions.TryGetTypeInfo(typeof(OrderShipped), out _));
        Assert.False(withoutFallback.JsonOptions.TryGetTypeInfo(typeof(OrderBilled), out _));
        Assert.Same(withoutFallback.JsonOptions.TypeInfoResolver, withoutFallback.JsonTypeInfoResolver);
        Assert.Equal(JsonNamingPolicy.CamelCase, withoutFallback.JsonOptions.PropertyNamingPolicy);
    }

    [Fact]
    public void The_chain_is_frozen_once_used()
    {
        var options = new SerializationOptions();
        _ = options.JsonOptions;

        Assert.Throws<InvalidOperationException>(() => options.AddJsonContext(ParcelJson.Default));
        Assert.Throws<InvalidOperationException>(() => options.JsonReflectionFallback = false);
    }

    [Fact]
    public void Without_dynamic_code_a_typed_upcaster_is_called_through_its_public_method()
    {
        var call = MessageUpcasterRegistry.ReflectionTypedCall(typeof(ParcelUpcaster), typeof(ParcelV1), typeof(ParcelV2));

        Assert.NotNull(call);
        Assert.Equal(new ParcelV2("A-1", 0), call(new ParcelUpcaster(), new ParcelV1("A-1")));
        Assert.Null(MessageUpcasterRegistry.ReflectionTypedCall(typeof(HiddenParcelUpcaster), typeof(ParcelV1), typeof(ParcelV2)));
    }

    // --- metadata -------------------------------------------------------------------------------------

    public record Label(string Text);

    public readonly record struct TenantCode(int Value) : IParsable<TenantCode>, IFormattable
    {
        public static TenantCode Parse(string s, IFormatProvider? provider) => new(int.Parse(s.TrimStart('T', '-'), provider));

        public static bool TryParse(string? s, IFormatProvider? provider, out TenantCode result) => throw new NotSupportedException();

        public string ToString(string? format, IFormatProvider? formatProvider) => $"T-{Value.ToString(formatProvider)}";
    }

    public readonly record struct HiddenCode(int Value) : IParsable<HiddenCode>, IFormattable
    {
        static HiddenCode IParsable<HiddenCode>.Parse(string s, IFormatProvider? provider) => new(int.Parse(s.TrimStart('H'), provider));

        static bool IParsable<HiddenCode>.TryParse(string? s, IFormatProvider? provider, out HiddenCode result) => throw new NotSupportedException();

        public string ToString(string? format, IFormatProvider? formatProvider) => $"H{Value.ToString(formatProvider)}";
    }

    [Fact]
    public void Metadata_json_values_ask_the_registered_resolvers_before_reflection()
    {
        // renames the property of Label — proves the registered resolver is asked before reflection
        MetadataSerializer.AddJsonTypeInfoResolver(new RenamingResolver(typeof(Label), "label-text"));

        var text = MetadataSerializer.Serialize(new Label("vip"));

        Assert.Equal("""{"label-text":"vip"}""", text);
        Assert.Equal(new Label("vip"), MetadataSerializer.Deserialize<Label>(text));
        Assert.Equal("""{"Service":"web","Instance":2}""", MetadataSerializer.Serialize(new MetadataTests.Origin("web", 2)));
    }

    public record Badge(string Code);

    /// <summary>Metadata for one type only (the chain is shared by all tests), with its first property renamed.</summary>
    private sealed class RenamingResolver(Type type, string name) : IJsonTypeInfoResolver
    {
        private readonly DefaultJsonTypeInfoResolver _inner = new()
        {
            Modifiers =
            {
                info =>
                {
                    if (info.Type == type) info.Properties[0].Name = name;
                },
            },
        };

        public JsonTypeInfo? GetTypeInfo(Type requested, JsonSerializerOptions options) =>
            requested == type ? _inner.GetTypeInfo(requested, options) : null;
    }

    [Fact]
    public void A_resolver_added_to_the_messenger_also_serves_metadata_values()
    {
        new SerializationOptions().AddJsonTypeInfoResolver(new RenamingResolver(typeof(Badge), "badge"));

        Assert.Equal("""{"badge":"gold"}""", MetadataSerializer.Serialize(new Badge("gold")));
    }

    [Fact]
    public void Custom_parsable_metadata_uses_its_parse_method_and_invariant_format()
    {
        var envelope = new Envelope(new OrderBilled(Guid.NewGuid()));
        var tenant = new MetadataKey<TenantCode>("tenant");
        var hidden = new MetadataKey<HiddenCode?>("hidden");

        envelope.SetMetadata(tenant, new TenantCode(42));
        envelope.SetMetadata(hidden, new HiddenCode(7));

        Assert.Equal("T-42", envelope.Headers["tenant"]);
        Assert.Equal(new TenantCode(42), envelope.GetMetadata(tenant));
        Assert.Equal("H7", envelope.Headers["hidden"]);
        Assert.Equal(new HiddenCode(7), envelope.GetMetadata(hidden));
        Assert.True(MetadataSerializer.CanDeserialize(typeof(TenantCode)));

        MetadataSerializer.AddParsable<HiddenCode>();
        Assert.Equal(new HiddenCode(8), MetadataSerializer.Deserialize<HiddenCode>("H8"));
        Assert.Equal(12.5m, MetadataSerializer.Deserialize<decimal>(12.5m.ToString(CultureInfo.InvariantCulture)));
    }
}
