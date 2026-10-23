namespace Shop.Modules.Payments.Infrastructure;

public sealed class PaymentGatewayUnavailableException() : Exception("The payment gateway is not responding");

/// <summary>Fake external payment gateway. When it is down every call fails — the error policy retries.</summary>
public sealed class PaymentGateway
{
    public bool IsDown { get; set; }

    public async Task AuthorizeAsync(string customer, decimal amount, CancellationToken cancellationToken)
    {
        await Task.Delay(10, cancellationToken);
        if (IsDown) throw new PaymentGatewayUnavailableException();
    }
}
