namespace NotificationSystemDemo.Shared.Contracts.Orders;

public sealed record OrderResponse(
    Guid Id,
    string CustomerName,
    string ProductName,
    int Quantity,
    decimal UnitPrice,
    decimal TotalAmount,
    DateTime CreatedAtUtc);
