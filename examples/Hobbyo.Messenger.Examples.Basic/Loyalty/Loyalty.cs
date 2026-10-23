using System.Collections.Concurrent;
using CoffeeShop.Infrastructure.Output;
using CoffeeShop.Ordering;
using Hobbyo.Messenger;

namespace CoffeeShop.Loyalty;

public sealed class LoyaltyCard
{
    public ConcurrentDictionary<string, int> Points { get; } = new();
}

[Handler]
public static class Loyalty
{
    public static void Handle(OrderPlaced e, LoyaltyCard card)
    {
        var points = card.Points.AddOrUpdate(e.Customer, 10, (_, p) => p + 10);
        Narrator.Say($"Loyalty: {e.Customer} has {points} points");
    }
}
