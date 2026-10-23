namespace Shop.Contracts;

/// <summary>Fixed ids of the seeded demo data, shared by the Fulfillment seed and the driver (demo only).</summary>
public static class DemoData
{
    public static readonly Guid Catan = new("00000000-0000-0000-0000-0000000000c1");

    public static readonly Guid Alice = new("00000000-0000-0000-0000-0000000000a1");

    /// <summary>Has 100 — not enough for Catan.</summary>
    public static readonly Guid Bob = new("00000000-0000-0000-0000-0000000000b1");

    /// <summary>Pays through a provider adapter that still publishes <c>PaymentCompleted</c> v1.</summary>
    public static readonly Guid Carol = new("00000000-0000-0000-0000-0000000000c2");
}
