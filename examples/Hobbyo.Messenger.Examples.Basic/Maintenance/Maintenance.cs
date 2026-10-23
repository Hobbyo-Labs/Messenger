using CoffeeShop.Infrastructure.Output;
using Hobbyo.Messenger;

namespace CoffeeShop.Maintenance;

public record DescaleMachine;

public record RepairGrinder;

public sealed class MachineBusyException(string message) : Exception(message);

public sealed class GrinderJammedException(string message) : Exception(message);

public sealed class MachineState
{
    public int DescaleAttempts;
    public int RepairAttempts;
}

[Handler]
public static class Maintenance
{
    /// <summary>Fails twice, then succeeds — the error policy <c>Retry(3)</c> absorbs it.</summary>
    public static void Handle(DescaleMachine command, MachineState state)
    {
        var attempt = Interlocked.Increment(ref state.DescaleAttempts);
        if (attempt < 3)
        {
            Narrator.Problem($"Descaling: attempt {attempt} — the machine is busy");
            throw new MachineBusyException("Machine is busy");
        }

        Narrator.Say($"Descaling: attempt {attempt} — done");
    }

    /// <summary>Always fails — ends up in the dead letter queue once the retries are used up.</summary>
    public static void Handle(RepairGrinder command, MachineState state)
    {
        var attempt = Interlocked.Increment(ref state.RepairAttempts);
        Narrator.Problem($"Grinder repair: attempt {attempt} — jammed");
        throw new GrinderJammedException("Grinder is jammed");
    }
}
