using Shop.Infrastructure.Output;
using Shop.Modules.Customers.Contracts;
using Shop.Modules.Customers.Domain;

namespace Shop.Scenarios;

public sealed class DuplicateEmail : Scenario
{
    public override string Title => "Uniqueness across aggregates — [InTransaction] e-mail index";

    public override string Description => "Carol registers fine; then someone registers again with Alice's e-mail (different case).";

    public override async Task RunAsync(ShopClient shop)
    {
        await shop.RequestAsync(null, bus => bus.InvokeAsync<Customer>(new RegisterCustomer(Guid.CreateVersion7(), "Carol", "carol@shop.test")));
        await shop.ExpectRollbackAsync(() =>
            shop.RequestAsync(null, bus => bus.InvokeAsync<Customer>(new RegisterCustomer(Guid.CreateVersion7(), "Alice Two", "ALICE@shop.test"))));

        Narrator.Contrast("with an async handler the duplicate would be found only after the commit — the second customer " +
                          "would already exist and the failing handler would end up in the dead letter queue.");
    }
}
