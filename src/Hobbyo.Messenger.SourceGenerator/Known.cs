using System;
using System.Collections.Generic;
using System.Linq;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Hobbyo.Messenger.SourceGenerator;

/// <summary>Names shared by the generator and the analyzer — keep in sync with the runtime defaults.</summary>
internal static class Known
{
    public const string EnabledProperty = "build_property.HobbyoMessengerSourceGenerator";
    public const string MethodNamesProperty = "build_property.HobbyoMessengerHandlerMethodNames";

    public const string ManifestsType = "Hobbyo.Messenger.Generated.GeneratedMessengerManifests";
    public const string ManifestType = "Hobbyo.Messenger.Generated.GeneratedManifest";
    public const string HandlerAttribute = "Hobbyo.Messenger.HandlerAttribute";
    public const string NotHandlerAttribute = "Hobbyo.Messenger.NotHandlerAttribute";
    public const string MessageIdentityAttribute = "Hobbyo.Messenger.MessageIdentityAttribute";

    /// <summary>Core <c>HandlerDiscoveryOptions.MethodNames</c> defaults.</summary>
    public static readonly string[] CoreMethodNames = ["Handle", "HandleAsync", "Consume", "ConsumeAsync"];

    /// <summary>CQRS: saga <c>Start</c>/<c>StartAsync</c>/<c>NotFound</c>, use case <c>ExecuteAsync</c> and <c>On</c> listeners.</summary>
    public static readonly string[] CqrsMethodNames = ["Start", "StartAsync", "NotFound", "ExecuteAsync", "On"];

    /// <summary>Core <c>HandlerDiscoveryOptions.SuspiciousMethodPrefixes</c> defaults (MSG001).</summary>
    public static readonly string[] SuspiciousPrefixes = ["Handle", "Consume", "On"];

    public static bool IsEnabled(AnalyzerConfigOptions options) =>
        !options.TryGetValue(EnabledProperty, out var value) || !string.Equals(value?.Trim(), "false", StringComparison.OrdinalIgnoreCase);

    /// <summary>Extra handler method names from MSBuild (<c>;</c> or <c>,</c> separated).</summary>
    public static IEnumerable<string> ExtraMethodNames(AnalyzerConfigOptions options) =>
        options.TryGetValue(MethodNamesProperty, out var value) && value is not null
            ? value.Split([';', ','], StringSplitOptions.RemoveEmptyEntries).Select(n => n.Trim()).Where(n => n.Length > 0)
            : [];
}
