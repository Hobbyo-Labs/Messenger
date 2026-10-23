namespace Hobbyo.Messenger.SourceGenerator.Tests;

public class AnalyzerTests
{
    [Fact]
    public async Task Reports_suspicious_methods_on_handler_classes()
    {
        var diagnostics = await Harness.AnalyzeAsync("""
            using Hobbyo.Messenger;

            [MessageIdentity("shop.order-placed")] public sealed record OrderPlaced;
            public sealed record Plain;

            [Handler]
            public sealed class OrderHandler
            {
                public void Handle(OrderPlaced message) { }
                public void HandleOrder(Plain message) { }        // MSG001: prefix
                public void OnPlaced(Plain message) { }           // MSG001: prefix
                public void Process(OrderPlaced message) { }      // MSG001: [MessageIdentity] parameter
                public void Format(Plain message) { }             // fine
                [NotHandler] public void HandleLater(Plain m) { } // fine
                private void HandleInternal(Plain message) { }    // fine: not public
            }

            public sealed class NotAHandlerClass
            {
                public void HandleOrder(Plain message) { }        // fine: only [Handler] classes are checked
            }
            """);

        Assert.Equal(["HandleOrder", "OnPlaced", "Process"],
            diagnostics.Where(d => d.Id == "MSG001").Select(d => d.GetMessage().Split('\'')[1].Split('.')[1]).Order());
        Assert.Equal(3, diagnostics.Length);
    }

    [Fact]
    public async Task Reports_handler_methods_without_parameters()
    {
        var diagnostics = await Harness.AnalyzeAsync("""
            [Hobbyo.Messenger.Handler]
            public static class Handlers
            {
                public static void Handle() { }
                public static System.Threading.Tasks.Task ConsumeAsync(int message) => System.Threading.Tasks.Task.CompletedTask;
            }
            """);

        var diagnostic = Assert.Single(diagnostics);
        Assert.Equal("MSG003", diagnostic.Id);
        Assert.Contains("Handlers.Handle", diagnostic.GetMessage());
    }

    [Fact]
    public async Task Extra_method_names_from_msbuild_are_handler_names()
    {
        var diagnostics = await Harness.AnalyzeAsync(
            "[Hobbyo.Messenger.Handler] public sealed class H { public void HandleIt(int m) { } public void Run() { } }",
            new() { ["HobbyoMessengerHandlerMethodNames"] = "HandleIt;Run" });

        Assert.Equal("MSG003", Assert.Single(diagnostics).Id);
    }

    [Fact]
    public async Task Reports_empty_message_identity()
    {
        var diagnostics = await Harness.AnalyzeAsync("""
            [Hobbyo.Messenger.MessageIdentity("")] public sealed record A;
            [Hobbyo.Messenger.MessageIdentity("  ")] public readonly record struct B;
            [Hobbyo.Messenger.MessageIdentity("shop.c")] public sealed record C;
            """);

        Assert.Equal(["A", "B"], diagnostics.Where(d => d.Id == "MSG010").Select(d => d.GetMessage().Split('\'')[1]).Order());
        Assert.Equal(2, diagnostics.Length);
    }

    [Fact]
    public async Task Abstract_and_not_handler_classes_are_not_checked()
    {
        var diagnostics = await Harness.AnalyzeAsync("""
            [Hobbyo.Messenger.Handler] public abstract class Base { public void Handle() { } public void HandleX(int m) { } }
            [Hobbyo.Messenger.Handler, Hobbyo.Messenger.NotHandler] public sealed class Off { public void Handle() { } }
            """);

        Assert.Empty(diagnostics);
    }

    [Fact]
    public async Task Switched_off_reports_nothing()
    {
        var diagnostics = await Harness.AnalyzeAsync(
            "[Hobbyo.Messenger.Handler] public sealed class H { public void Handle() { } } [Hobbyo.Messenger.MessageIdentity(\"\")] public sealed record A;",
            new() { ["HobbyoMessengerSourceGenerator"] = "false" });

        Assert.Empty(diagnostics);
    }
}
