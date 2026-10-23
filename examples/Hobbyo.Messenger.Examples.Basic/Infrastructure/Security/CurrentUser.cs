namespace CoffeeShop.Infrastructure.Security;

/// <summary>
/// Who is calling. Scoped: in a real app it is filled from the HTTP request; in async handlers it is restored
/// from the envelope by <see cref="Messaging.CurrentUserPropagator"/>.
/// </summary>
public sealed class CurrentUser
{
    public string Name { get; set; } = "anonymous";

    public bool IsStaff { get; set; }
}
