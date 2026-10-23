namespace Shop.Infrastructure.Output;

/// <summary>Colored console output for the demo.</summary>
public static class Narrator
{
    private static readonly Lock Gate = new();
    private static int _scenario;

    public static string Short(Guid id) => id.ToString("N")[^6..];

    public static void Scenario(string title, string description)
    {
        lock (Gate)
        {
            Console.WriteLine();
            Console.ForegroundColor = ConsoleColor.Cyan;
            Console.WriteLine($"━━ {++_scenario}. {title} " + new string('━', Math.Max(3, 70 - title.Length)));
            Console.ForegroundColor = ConsoleColor.DarkCyan;
            Console.WriteLine($"   {description}");
            Console.ResetColor();
        }
    }

    /// <summary>What happened in the domain (handler output) or a note from the scenario.</summary>
    public static void Say(string text) => Write(ConsoleColor.White, "   " + text);

    /// <summary>Middleware / infrastructure output.</summary>
    public static void Trace(string text) => Write(ConsoleColor.DarkGray, "   " + text);

    public static void Result(string text) => Write(ConsoleColor.Green, "   ✔ " + text);

    public static void Problem(string text) => Write(ConsoleColor.Yellow, "   ✖ " + text);

    /// <summary>An exception inside the call tree, already indented by the caller.</summary>
    public static void Failure(string text) => Write(ConsoleColor.Yellow, "   " + text);

    /// <summary>How the asynchronous version (saga / async handler) would behave instead.</summary>
    public static void Contrast(string text) => Write(ConsoleColor.Magenta, "   ⚖ " + text);

    private static void Write(ConsoleColor color, string text)
    {
        lock (Gate)
        {
            Console.ForegroundColor = color;
            Console.WriteLine(text);
            Console.ResetColor();
        }
    }
}
