using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Xml.Serialization;
using Hobbyo.Messenger.ErrorHandling;
using Hobbyo.Messenger.Serialization;
using Hobbyo.Messenger.Upcasting.Fixtures;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.Tests;

// item-added: v1 → v2 typed (adds Quantity), v2 → v3 JSON (Name renamed to Title) — a mixed chain.
[MessageIdentity("upcasting.item-added", Version = 1)]
public sealed record ItemAddedV1(Guid Id, string Name);

[MessageIdentity("upcasting.item-added", Version = 2)]
public sealed record ItemAddedV2(Guid Id, string Name, int Quantity);

[MessageIdentity("upcasting.item-added", Version = 3)]
public sealed record ItemAdded(Guid Id, string Title, int Quantity);

public sealed class ItemAddedV1ToV2 : IUpcaster<ItemAddedV1, ItemAddedV2>
{
    public ItemAddedV2 Upcast(ItemAddedV1 message) => new(message.Id, message.Name, Quantity: 1);
}

public sealed class ItemAddedV2ToV3 : IJsonUpcaster
{
    public string MessageType => "upcasting.item-added";

    public int FromVersion => 2;

    public JsonNode Upcast(JsonNode payload)
    {
        payload["title"] = payload["name"]!.DeepClone();
        payload.AsObject().Remove("name");
        return payload;
    }
}

// member-renamed: the v1 CLR type is deleted, only a JSON step remains.
[MessageIdentity("upcasting.member-renamed", Version = 2)]
public sealed record MemberRenamed(Guid MemberId, string DisplayName);

public sealed class MemberRenamedV1ToV2 : IJsonUpcaster
{
    public string MessageType => "upcasting.member-renamed";

    public int FromVersion => 1;

    public JsonNode Upcast(JsonNode payload)
    {
        payload["displayName"] = $"{payload["firstName"]} {payload["lastName"]}";
        return payload;
    }
}

// XML-serialized message with a typed step (XmlSerializer needs settable properties and a parameterless constructor).
[MessageIdentity("upcasting.xml-note", Version = 1)]
public sealed class XmlNoteV1
{
    public string Text { get; set; } = "";
}

[MessageIdentity("upcasting.xml-note", Version = 2)]
public sealed class XmlNote
{
    public string Text { get; set; } = "";

    public string Author { get; set; } = "";
}

public sealed class XmlNoteV1ToV2 : IUpcaster<XmlNoteV1, XmlNote>
{
    public XmlNote Upcast(XmlNoteV1 message) => new() { Text = message.Text, Author = "unknown" };
}

/// <summary>A tiny non-JSON format proving the serializer seam.</summary>
public sealed class XmlMessageSerializer : IMessageSerializer
{
    public string ContentType => "application/xml";

    public byte[] Serialize(object message, Type type)
    {
        using var stream = new MemoryStream();
        new XmlSerializer(type).Serialize(stream, message);
        return stream.ToArray();
    }

    public object Deserialize(ReadOnlyMemory<byte> body, Type type)
    {
        using var stream = new MemoryStream(body.ToArray());
        return new XmlSerializer(type).Deserialize(stream)!;
    }
}

public sealed record AnonymousCommand(Guid Id);

public static class AnonymousCommandHandler
{
    public static void Handle(AnonymousCommand command) { }
}

public class UpcastingTests
{
    private static readonly JsonSerializerOptions Web = new(JsonSerializerDefaults.Web);

    private static SerializedEnvelope Stored(string type, int version, object payload, string contentType = ContentTypes.Json) => new()
    {
        Id = Guid.NewGuid(),
        MessageType = type,
        MessageVersion = version,
        Mode = DeliveryMode.Publish,
        CorrelationId = Guid.NewGuid(),
        CreatedAt = DateTimeOffset.UtcNow,
        ContentType = contentType,
        Body = payload as byte[] ?? JsonSerializer.SerializeToUtf8Bytes(payload, Web),
    };

    private static IEnvelopeSerializer Serializer(TestHost host) => host.Services.GetRequiredService<IEnvelopeSerializer>();

    [Fact]
    public async Task Mixed_chain_upcasts_typed_then_json_to_the_latest_version()
    {
        await using var host = await TestHost.StartAsync(_ => { });
        var id = Guid.NewGuid();

        var envelope = Serializer(host).Deserialize(Stored("upcasting.item-added", 1, new ItemAddedV1(id, "Catan")));

        Assert.Equal(new ItemAdded(id, "Catan", 1), envelope.Message);
        Assert.Equal(3, envelope.MessageVersion);
    }

    [Fact]
    public async Task Chain_starts_at_the_stored_version()
    {
        await using var host = await TestHost.StartAsync(_ => { });
        var id = Guid.NewGuid();

        var envelope = Serializer(host).Deserialize(Stored("upcasting.item-added", 2, new ItemAddedV2(id, "Dixit", 4)));

        Assert.Equal(new ItemAdded(id, "Dixit", 4), envelope.Message);
    }

    [Fact]
    public async Task Json_step_upcasts_a_version_whose_type_was_deleted()
    {
        await using var host = await TestHost.StartAsync(_ => { });
        var id = Guid.NewGuid();

        var envelope = Serializer(host).Deserialize(Stored("upcasting.member-renamed", 1, new { memberId = id, firstName = "Ada", lastName = "Lovelace" }));

        Assert.Equal(new MemberRenamed(id, "Ada Lovelace"), envelope.Message);
        Assert.Equal(2, envelope.MessageVersion);
    }

    [Fact]
    public async Task Latest_version_round_trips_without_upcasting()
    {
        await using var host = await TestHost.StartAsync(_ => { });
        var serializer = Serializer(host);
        var message = new ItemAdded(Guid.NewGuid(), "Azul", 2);
        var original = new Envelope(message) { MessageType = "upcasting.item-added", MessageVersion = 3, Mode = DeliveryMode.Send, Headers = { ["tenant"] = "t1" } };

        var stored = serializer.Serialize(original);
        var restored = serializer.Deserialize(stored);

        Assert.Equal(ContentTypes.Json, stored.ContentType);
        Assert.Equal(message, restored.Message);
        Assert.Equal(original.Id, restored.Id);
        Assert.Equal("t1", restored.Headers["tenant"]);
    }

    [Fact]
    public async Task Too_new_version_is_retried_with_a_cooldown_not_dead_lettered()
    {
        await using var host = await TestHost.StartAsync(_ => { });

        var ex = Assert.Throws<MessageVersionTooNewException>(() => Serializer(host)
            .Deserialize(Stored("upcasting.item-added", 4, new { id = Guid.NewGuid() })));

        Assert.Equal(3, ex.LatestKnownVersion);
        var errors = host.Services.GetRequiredService<Configuration.MessengerOptions>().ErrorHandling;
        Assert.All(Enumerable.Range(1, 4), attempt => Assert.IsType<ErrorDecision.RetryAfterDecision>(errors.Decide(ex, attempt)));
        Assert.IsType<ErrorDecision.DeadLetterDecision>(errors.Decide(ex, 5));
    }

    [Fact]
    public async Task Unknown_message_type_and_content_type_are_reported()
    {
        await using var host = await TestHost.StartAsync(_ => { });
        var serializer = Serializer(host);

        Assert.Throws<UnknownMessageTypeException>(() => serializer.Deserialize(Stored("upcasting.nobody-knows", 1, new { })));
        var ex = Assert.Throws<UnsupportedContentTypeException>(() =>
            serializer.Deserialize(Stored("upcasting.item-added", 3, new byte[] { 1, 2 }, "application/x-protobuf")));
        Assert.IsType<ErrorDecision.RetryAfterDecision>(host.Services.GetRequiredService<Configuration.MessengerOptions>().ErrorHandling.Decide(ex, 1));
    }

    [Fact]
    public async Task Stored_messages_need_an_explicit_identity_unless_relaxed()
    {
        await using var strict = await TestHost.StartAsync(_ => { });
        await using var relaxed = await TestHost.StartAsync(o => o.Serialization.RequireStableIdentity = false);
        var envelope = new Envelope(new AnonymousCommand(Guid.NewGuid())) { MessageType = typeof(AnonymousCommand).FullName!, Mode = DeliveryMode.Send };

        var ex = Assert.Throws<MessengerException>(() => strict.Services.GetRequiredService<IEnvelopeSerializer>().Serialize(envelope));
        Assert.Contains("[MessageIdentity", ex.Message);
        Assert.NotEmpty(relaxed.Services.GetRequiredService<IEnvelopeSerializer>().Serialize(envelope).Body);
    }

    [Fact]
    public async Task Handled_message_routed_to_a_remote_transport_needs_an_identity_at_startup()
    {
        var ex = await Assert.ThrowsAsync<MessengerConfigurationException>(() => TestHost.StartAsync(o =>
        {
            o.Discovery.AddHandler(typeof(AnonymousCommandHandler));
            o.Routing.Route<AnonymousCommand>(new Uri("nats://default"));
        }));

        var error = Assert.Single(ex.Errors);
        Assert.StartsWith(Handlers.DiagnosticCodes.MissingMessageIdentity, error);
        Assert.Contains(nameof(AnonymousCommand), error);
    }

    [Fact]
    public async Task Broken_chains_fail_at_startup()
    {
        var ex = await Assert.ThrowsAsync<MessengerConfigurationException>(() =>
            TestHost.StartAsync(o => o.Discovery.IncludeAssemblyOf<GapV1>()));

        // the fixtures assembly also holds a broken [OrderedBy] (MSG011, see OrderingTests)
        Assert.All(ex.Errors.Where(e => !e.StartsWith(Handlers.DiagnosticCodes.InvalidOrdering, StringComparison.Ordinal)),
            e => Assert.StartsWith(Handlers.DiagnosticCodes.InvalidUpcasting, e));
        Assert.Contains(ex.Errors, e => e.Contains("fixtures.gap") && e.Contains("v1 → v2"));
        Assert.Contains(ex.Errors, e => e.Contains("fixtures.duplicate") && e.Contains("more than one"));
        Assert.Contains(ex.Errors, e => e.Contains(nameof(SkippingUpcaster)) && e.Contains("next version"));
    }

    [Fact]
    public async Task Formats_are_chosen_per_message_and_read_back_by_content_type()
    {
        await using var host = await TestHost.StartAsync(o => o.Serialization.For<XmlNote>(new XmlMessageSerializer()));
        var serializer = Serializer(host);
        var note = new Envelope(new XmlNote { Text = "hi", Author = "ada" }) { MessageType = "upcasting.xml-note", MessageVersion = 2 };
        var item = new Envelope(new ItemAdded(Guid.NewGuid(), "Catan", 1)) { MessageType = "upcasting.item-added", MessageVersion = 3 };

        var storedNote = serializer.Serialize(note);
        var storedItem = serializer.Serialize(item);

        Assert.Equal("application/xml", storedNote.ContentType);
        Assert.StartsWith("<?xml", Encoding.UTF8.GetString(storedNote.Body).TrimStart('﻿'));
        Assert.Equal(ContentTypes.Json, storedItem.ContentType);
        var restoredNote = (XmlNote)serializer.Deserialize(storedNote).Message;
        Assert.Equal(("hi", "ada"), (restoredNote.Text, restoredNote.Author));
        Assert.Equal(item.Message, serializer.Deserialize(storedItem).Message);
    }

    [Fact]
    public async Task Typed_steps_work_for_non_json_formats()
    {
        var xml = new XmlMessageSerializer();
        await using var host = await TestHost.StartAsync(o => o.Serialization.For<XmlNote>(xml));

        var envelope = Serializer(host)
            .Deserialize(Stored("upcasting.xml-note", 1, xml.Serialize(new XmlNoteV1 { Text = "old" }, typeof(XmlNoteV1)), "application/xml"));

        var note = Assert.IsType<XmlNote>(envelope.Message);
        Assert.Equal(("old", "unknown"), (note.Text, note.Author));
    }

    [Fact]
    public async Task Json_step_on_a_non_json_payload_is_a_clear_error()
    {
        var xml = new XmlMessageSerializer();
        await using var host = await TestHost.StartAsync(o => o.Serialization.Add(xml));

        var ex = Assert.Throws<MessengerException>(() => Serializer(host)
            .Deserialize(Stored("upcasting.member-renamed", 1, xml.Serialize(new XmlNoteV1(), typeof(XmlNoteV1)), "application/xml")));

        Assert.Contains("JSON upcasters only work with JSON payloads", ex.Message);
    }

    [Fact]
    public async Task Json_upcasters_for_a_message_written_in_another_format_fail_at_startup()
    {
        var ex = await Assert.ThrowsAsync<MessengerConfigurationException>(() =>
            TestHost.StartAsync(o => o.Serialization.For<ItemAdded>(new XmlMessageSerializer())));

        var error = Assert.Single(ex.Errors);
        Assert.Contains("upcasting.item-added", error);
        Assert.Contains("application/xml", error);
    }
}
