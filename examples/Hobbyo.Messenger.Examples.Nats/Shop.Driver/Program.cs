using Shop.Contracts;
using Shop.Driver;

// Usage:
//   driver                         run the scenarios (default)
//   driver place <alice|bob|carol> place one order and print its id
//   driver status <orderId>        print the order's current status
//   driver wait <orderId>          wait until the saga finishes the order
//   driver outbox                  rows waiting in Ordering's outbox
var api = ShopApi.FromEnvironment();
var command = args.FirstOrDefault() ?? "scenarios";
var timeout = TimeSpan.FromSeconds(90);

switch (command)
{
    case "place": // needs only Ordering — Fulfillment may be down
        await api.WaitUntilUpAsync(timeout, orderingOnly: true);
        var id = await api.PlaceOrderAsync(Customer(args.ElementAtOrDefault(1) ?? "alice"), DemoData.Catan, 1);
        Console.WriteLine(id);
        return 0;

    case "status":
        var current = (await api.GetOrderAsync(Guid.Parse(args[1])))!;
        Console.WriteLine($"order {Short(current.Id)}: {current.Status}");
        return 0;

    case "wait":
        var order = await api.WaitForOutcomeAsync(Guid.Parse(args[1]), timeout);
        Console.WriteLine($"order {Short(order.Id)}: {order.Status} {order.CancelReason ?? order.PaymentReference}");
        return 0;

    case "outbox":
        Console.WriteLine($"pending outbox rows in Ordering: {await api.PendingOutboxAsync()}");
        return 0;

    case "scenarios":
        await api.WaitUntilUpAsync(timeout);
        return await Scenarios.RunAsync(api, timeout) ? 0 : 1;

    default:
        Console.Error.WriteLine($"Unknown command '{command}'.");
        return 2;
}

static Guid Customer(string name) => name.ToLowerInvariant() switch
{
    "alice" => DemoData.Alice,
    "bob" => DemoData.Bob,
    "carol" => DemoData.Carol,
    _ => throw new ArgumentException($"Unknown customer '{name}' (alice, bob, carol)."),
};

static string Short(Guid id) => id.ToString()[^6..];
