namespace CoffeeShop.Infrastructure.Output;

/// <summary>Formatted console output.</summary>
public static class Narrator
{
    private static readonly object Lock = new();
    private static int _step;

    public static void Step(string title, string description)
    {
        lock (Lock)
        {
            Console.WriteLine();
            Console.ForegroundColor = ConsoleColor.Cyan;
            Console.WriteLine($"━━ {++_step}. {title} " + new string('━', Math.Max(3, 70 - title.Length)));
            Console.ResetColor();
            Console.ForegroundColor = ConsoleColor.DarkCyan;
            Console.WriteLine($"   {description}");
            Console.ResetColor();
        }
    }

    /// <summary>What happened in the domain (handler output).</summary>
    public static void Say(string text) => Write(ConsoleColor.White, "   " + text);

    /// <summary>Middleware / infrastructure output.</summary>
    public static void Trace(string text) => Write(ConsoleColor.DarkGray, "   " + text);

    public static void Result(string text) => Write(ConsoleColor.Green, "   ✔ " + text);

    public static void Problem(string text) => Write(ConsoleColor.Yellow, "   ✖ " + text);

    private static void Write(ConsoleColor color, string text)
    {
        lock (Lock)
        {
            Console.ForegroundColor = color;
            Console.WriteLine(text);
            Console.ResetColor();
        }
    }
}
