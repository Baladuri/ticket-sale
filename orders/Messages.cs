namespace Orders;

// What Orders sends. Other services keep their own copy of the fields they need.

/// <summary>Sent to payment.commands. A resend has a new MessageId but the same IdempotencyKey.</summary>
public sealed record ChargePayment(
    Guid MessageId, Guid OrderId, string IdempotencyKey, int AmountCents, string Currency, string PaymentMethod)
{
    public string Type => nameof(ChargePayment);
}
