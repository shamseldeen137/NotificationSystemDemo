namespace NotificationSystemDemo.Shared.Contracts.Orders;

public sealed record CreateOrderRequest(
    string CustomerName,
    string ProductName,
    int Quantity,
    decimal UnitPrice);
