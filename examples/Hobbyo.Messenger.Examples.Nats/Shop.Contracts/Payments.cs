using System.Text.Json.Nodes;
using Hobbyo.Messenger;
using Hobbyo.Messenger.Cqrs;

namespace Shop.Contracts;

// Owned by the Payments module (stream PAYMENTS, subjects hobbyo.payment.>).

[MessageIdentity("payment.charge-payment")]
public record ChargePayment(Guid OrderId, Guid CustomerId, decimal Amount) : ICommand, IIntegrationMessage;

/// <summary>Version 2 added <see cref="PaymentReference"/>. Version 1 has no CLR type any more — <see cref="PaymentCompletedV1ToV2"/> upcasts it.</summary>
[MessageIdentity("payment.payment-completed", Version = 2)]
public record PaymentCompleted(Guid OrderId, decimal Amount, string PaymentReference) : IEvent, IIntegrationMessage;

[MessageIdentity("payment.payment-failed")]
public record PaymentFailed(Guid OrderId, string Reason) : IEvent, IIntegrationMessage;

/// <summary>
/// v1 → v2 on the JSON payload: a producer that was not upgraded yet still sends v1. Consumers only know v2;
/// the messenger runs this step when it reads a v1 message (from NATS, the outbox or a dead letter). Found by assembly scanning.
/// </summary>
public sealed class PaymentCompletedV1ToV2 : IJsonUpcaster
{
    public string MessageType => "payment.payment-completed";

    public int FromVersion => 1;

    public JsonNode Upcast(JsonNode payload)
    {
        payload["paymentReference"] = $"legacy-{payload["orderId"]}";
        return payload;
    }
}
