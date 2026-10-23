using Hobbyo.Messenger.Cqrs;
using Shop.Modules.Customers.Contracts;

namespace Shop.Modules.Customers.Domain;

/// <summary>
/// A customer knows only its own e-mail — whether it is unique across ALL customers can't be checked here.
/// That's the job of the <c>[InTransaction]</c> e-mail index (Customers/Application/Projections).
/// </summary>
public sealed class Customer : Aggregate<Guid, CustomerEvent>
{
    private Customer() { } // EF

    public string Name { get; private set; } = "";
    public string Email { get; private set; } = "";

    public static Customer Handle(RegisterCustomer command)
    {
        if (string.IsNullOrWhiteSpace(command.Name)) throw new ArgumentException("A customer needs a name.", nameof(command));
        if (!command.Email.Contains('@')) throw new ArgumentException($"'{command.Email}' is not an e-mail address.", nameof(command));

        var customer = new Customer();
        customer.Record(new CustomerRegistered(command.CustomerId, command.Name, command.Email.Trim().ToLowerInvariant()));
        return customer;
    }

    protected override void Apply(CustomerEvent @event)
    {
        switch (@event)
        {
            case CustomerRegistered e:
                Id = e.CustomerId;
                Name = e.Name;
                Email = e.Email;
                break;
        }
    }
}
