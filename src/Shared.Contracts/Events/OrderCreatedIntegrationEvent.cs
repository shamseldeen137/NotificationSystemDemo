namespace NotificationSystemDemo.Shared.Contracts.Events;

public sealed record OrderCreatedIntegrationEvent(
    Guid OrderId,
    string CustomerName,
    string ProductName,
    int Quantity,
    decimal UnitPrice,
    decimal TotalAmount,
    DateTime OccurredOnUtc);
