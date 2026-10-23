namespace Shop.Scenarios;

public abstract class Scenario
{
    public abstract string Title { get; }

    public abstract string Description { get; }

    public abstract Task RunAsync(ShopClient shop);
}
