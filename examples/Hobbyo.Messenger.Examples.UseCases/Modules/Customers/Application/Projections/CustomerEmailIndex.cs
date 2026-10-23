using Hobbyo.Messenger;
using Hobbyo.Messenger.Cqrs;
using Microsoft.EntityFrameworkCore;
using Shop.Infrastructure.Persistence;
using Shop.Modules.Customers.Contracts;

namespace Shop.Modules.Customers.Application.Projections;

/// <summary>Uniqueness across aggregates: one row per e-mail, the e-mail is the primary key (= unique constraint).</summary>
public sealed class CustomerEmail
{
    public string Email { get; set; } = "";
    public Guid CustomerId { get; set; }
}

public sealed class EmailTakenException(string email) : InvalidOperationException($"E-mail '{email}' is already registered.");

/// <summary>
/// <c>[InTransaction]</c>: runs inside the registration's transaction, so a duplicate fails the caller immediately and rolls
/// back the new customer too. (The unique constraint is the backstop for two registrations racing each other.)
/// </summary>
[Handler, InTransaction]
public static class CustomerEmailIndex
{
    public static async Task Handle(CustomerRegistered e, ShopDbContext db, CancellationToken ct)
    {
        if (await db.CustomerEmails.AnyAsync(x => x.Email == e.Email, ct))
            throw new EmailTakenException(e.Email);

        db.CustomerEmails.Add(new CustomerEmail { Email = e.Email, CustomerId = e.CustomerId });
    }
}
