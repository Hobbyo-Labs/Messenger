using Hobbyo.Messenger;

namespace CoffeeShop.Infrastructure.Messaging;

/// <summary>Typed envelope headers used by the shop.</summary>
public static class ShopMetadata
{
    public const string BranchHeader = "branch";

    /// <summary>Which branch of the coffee shop the order belongs to — set at the entry point, propagated to every follow-up message.</summary>
    public static readonly MetadataKey<string> Branch = new(BranchHeader);

    public static readonly MetadataKey<string> UserName = new("user-name");

    /// <summary>Typed: serialized as "True"/"False" and parsed back to a bool.</summary>
    public static readonly MetadataKey<bool> UserIsStaff = new("user-is-staff");
}
