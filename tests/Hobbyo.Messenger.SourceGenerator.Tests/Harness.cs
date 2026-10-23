using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using Hobbyo.Messenger.Generated;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Hobbyo.Messenger.SourceGenerator.Tests;

/// <summary>Compiles test sources against the real runtime (Hobbyo.Messenger + framework) and runs the generator / analyzer on them.</summary>
internal static class Harness
{
    private static readonly ImmutableArray<MetadataReference> References =
    [
        .. ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!).Split(Path.PathSeparator)
            .Where(p => Path.GetFileName(p).StartsWith("System.", StringComparison.Ordinal) || Path.GetFileName(p) is "mscorlib.dll" or "netstandard.dll")
            .Select(p => MetadataReference.CreateFromFile(p)),
        MetadataReference.CreateFromFile(typeof(GeneratedMessengerManifests).Assembly.Location),
        MetadataReference.CreateFromFile(typeof(HandlerAttribute).Assembly.Location),
    ];

    private static readonly CSharpParseOptions ParseOptions = new(LanguageVersion.Latest);

    private static int _assemblies;

    public static CSharpCompilation Compile(string source, bool withRuntime = true, LanguageVersion language = LanguageVersion.Latest) =>
        CSharpCompilation.Create(
            $"GeneratorTest{Interlocked.Increment(ref _assemblies)}",
            [CSharpSyntaxTree.ParseText(source, ParseOptions.WithLanguageVersion(language))],
            withRuntime ? References : References.RemoveRange(References.TakeLast(2)),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable,
                generalDiagnosticOption: ReportDiagnostic.Error));

    public static GeneratorRun Run(string source, Dictionary<string, string>? properties = null, bool withRuntime = true,
        LanguageVersion language = LanguageVersion.Latest)
    {
        var compilation = Compile(source, withRuntime, language);
        var driver = Driver(properties).RunGeneratorsAndUpdateCompilation(compilation, out var output, out var generatorDiagnostics);
        return new GeneratorRun(compilation, output, driver, generatorDiagnostics);
    }

    public static GeneratorDriver Driver(Dictionary<string, string>? properties = null) =>
        CSharpGeneratorDriver.Create(
            [new MessengerManifestGenerator().AsSourceGenerator()],
            parseOptions: ParseOptions,
            optionsProvider: new OptionsProvider(properties ?? new() { ["HobbyoMessengerSourceGenerator"] = "true" }),
            driverOptions: new GeneratorDriverOptions(IncrementalGeneratorOutputKind.None, trackIncrementalGeneratorSteps: true));

    public static async Task<ImmutableArray<Diagnostic>> AnalyzeAsync(string source, Dictionary<string, string>? properties = null)
    {
        var compilation = Compile(source);
        var options = new AnalyzerOptions([], new OptionsProvider(properties ?? new() { ["HobbyoMessengerSourceGenerator"] = "true" }));
        return await compilation.WithAnalyzers([new MessengerAnalyzer()], options).GetAnalyzerDiagnosticsAsync();
    }

    /// <summary>Emits the compilation and loads it into the test process — its module initializer registers the manifest.</summary>
    public static Assembly Load(Compilation compilation)
    {
        using var stream = new MemoryStream();
        var result = compilation.Emit(stream);
        Assert.True(result.Success, string.Join(Environment.NewLine, result.Diagnostics));
        return Assembly.Load(stream.ToArray());
    }

    private sealed class OptionsProvider(Dictionary<string, string> properties) : AnalyzerConfigOptionsProvider
    {
        public override AnalyzerConfigOptions GlobalOptions { get; } = new Options(properties.ToDictionary(p => "build_property." + p.Key, p => p.Value));

        public override AnalyzerConfigOptions GetOptions(SyntaxTree tree) => GlobalOptions;

        public override AnalyzerConfigOptions GetOptions(AdditionalText textFile) => GlobalOptions;
    }

    private sealed class Options(Dictionary<string, string> values) : AnalyzerConfigOptions
    {
        public override bool TryGetValue(string key, [NotNullWhen(true)] out string? value) => values.TryGetValue(key, out value);
    }
}

internal sealed record GeneratorRun(Compilation Input, Compilation Output, GeneratorDriver Driver, ImmutableArray<Diagnostic> GeneratorDiagnostics)
{
    /// <summary>The generated manifest source, or null when nothing was generated.</summary>
    public string? Source => Driver.GetRunResult().GeneratedTrees.SingleOrDefault()?.ToString();

    /// <summary>Compiler diagnostics of the output compilation (all warnings are errors).</summary>
    public IReadOnlyList<Diagnostic> CompileDiagnostics => Output.GetDiagnostics().Where(d => d.Severity >= DiagnosticSeverity.Warning).ToList();
}
