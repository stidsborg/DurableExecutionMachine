namespace Dormouse.Messages;

public record RefundPayment(string OrderId, decimal Amount);
