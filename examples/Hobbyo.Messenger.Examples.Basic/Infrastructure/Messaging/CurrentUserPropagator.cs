using CoffeeShop.Infrastructure.Security;
using Hobbyo.Messenger;
using Microsoft.Extensions.DependencyInjection;

namespace CoffeeShop.Infrastructure.Messaging;

/// <summary>
/// Custom metadata: carries the signed-in user across async hops.
/// <list type="bullet">
/// <item><see cref="Inject"/> runs for every new envelope, in the SENDER's scope → copy <see cref="CurrentUser"/> into headers.</item>
/// <item><see cref="Extract"/> runs for envelopes received from a transport, in the RECEIVER's new scope → restore <see cref="CurrentUser"/>.</item>
/// </list>
/// Handlers simply inject <see cref="CurrentUser"/> and don't care whether they run in an HTTP request or from a queue.
/// </summary>
public sealed class CurrentUserPropagator : IContextPropagator
{
    public void Inject(IServiceProvider scope, Envelope outgoing, IMessageContext? cause)
    {
        var user = scope.GetRequiredService<CurrentUser>();
        outgoing.SetMetadata(ShopMetadata.UserName, user.Name);
        outgoing.SetMetadata(ShopMetadata.UserIsStaff, user.IsStaff);
    }

    public void Extract(Envelope incoming, IServiceProvider scope)
    {
        var user = scope.GetRequiredService<CurrentUser>();
        if (incoming.TryGetMetadata(ShopMetadata.UserName, out var name)) user.Name = name;
        if (incoming.TryGetMetadata(ShopMetadata.UserIsStaff, out var isStaff)) user.IsStaff = isStaff;
    }
}
