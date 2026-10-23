namespace Shop.Infrastructure.Security;

/// <summary>Scoped: who sends the request (in a web app filled from the HTTP context).</summary>
public sealed class CurrentUser
{
    public Guid? CustomerId { get; set; }
}

/// <summary>Marks messages that only a signed-in customer may send.</summary>
public interface IRequiresLogin;
