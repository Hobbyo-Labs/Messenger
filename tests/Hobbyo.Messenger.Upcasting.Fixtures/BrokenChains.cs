namespace Hobbyo.Messenger.Upcasting.Fixtures;

// Gap: v1 and v3 exist, nothing converts v1 → v2.
[MessageIdentity("fixtures.gap", Version = 1)]
public sealed record GapV1(Guid Id);

[MessageIdentity("fixtures.gap", Version = 3)]
public sealed record Gap(Guid Id);

// Duplicate: two upcasters convert v1 → v2.
[MessageIdentity("fixtures.duplicate", Version = 1)]
public sealed record DuplicateV1(Guid Id);

[MessageIdentity("fixtures.duplicate", Version = 2)]
public sealed record Duplicate(Guid Id);

public sealed class DuplicateUpcasterA : IUpcaster<DuplicateV1, Duplicate>
{
    public Duplicate Upcast(DuplicateV1 message) => new(message.Id);
}

public sealed class DuplicateUpcasterB : IUpcaster<DuplicateV1, Duplicate>
{
    public Duplicate Upcast(DuplicateV1 message) => new(message.Id);
}

// Skips a version: v1 → v3 in one step.
[MessageIdentity("fixtures.skip", Version = 1)]
public sealed record SkipV1(Guid Id);

[MessageIdentity("fixtures.skip", Version = 3)]
public sealed record Skip(Guid Id);

public sealed class SkippingUpcaster : IUpcaster<SkipV1, Skip>
{
    public Skip Upcast(SkipV1 message) => new(message.Id);
}

// Ordering by a member that does not exist (MSG011).
[OrderedBy("Missing")]
public sealed record BrokenOrdered(Guid Id);
